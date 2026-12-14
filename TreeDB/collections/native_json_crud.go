package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/txnhistory"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
)

// Existing Collection methods own one original ConditionalTxn. The callback
// scope completes before CommitNative: logical reprepare never invokes a body.
func (c *Collection) nativeUpdateBatch(items []UpdateBatchItem) ([]UpdateBatchResult, error) {
	results, _, err := c.nativeUpdateBatchMode(items, updateBatchModeAny, nil)
	return results, err
}

// A conditional decline closes the original private transaction without claiming
// an identity. The same captured metadata and encoded old/new scalar states are
// used by ordinary callbacks and structured BSON updates.
func (c *Collection) nativeUpdateBatchMode(items []UpdateBatchItem, mode updateBatchMode, bsonItems []BSONSetUpdateBatchItem) ([]UpdateBatchResult, bool, error) {
	return c.nativeUpdateBatchModeObserved(items, mode, bsonItems, nil)
}

func (c *Collection) nativeUpdateBatchModeObserved(items []UpdateBatchItem, mode updateBatchMode, bsonItems []BSONSetUpdateBatchItem, retry *nativeBSONSetRetry) (results []UpdateBatchResult, complete bool, resultErr error) {
	return c.nativeUpdateBatchModeWithJournal(items, mode, bsonItems, retry, nil)
}

func (c *Collection) nativeUpdateBatchModeWithJournal(items []UpdateBatchItem, mode updateBatchMode, bsonItems []BSONSetUpdateBatchItem, retry *nativeBSONSetRetry, journal *nativeOperationJournal) ([]UpdateBatchResult, bool, error) {
	return c.nativeUpdateBatchModeWithJournalDst(items, mode, bsonItems, retry, journal, nil)
}

func (c *Collection) nativeUpdateBatchModeWithJournalDst(items []UpdateBatchItem, mode updateBatchMode, bsonItems []BSONSetUpdateBatchItem, retry *nativeBSONSetRetry, journal *nativeOperationJournal, resultDst []UpdateBatchResult) ([]UpdateBatchResult, bool, error) {
	if retry != nil {
		retry.rowConflict = false
	}
	if c.manager.isClosing() {
		return nil, false, backenddb.ErrClosed
	}
	// Preserve the ordinary empty-batch fast path. Structured batches still
	// validate the captured BSON role, including when the input is empty.
	if bsonItems == nil && len(items) == 0 {
		return nil, true, nil
	}
	lockVector, _, err := c.prepareNativeProducerMutationLock()
	if err != nil {
		return nil, false, err
	}
	defer lockVector.unlock()
	tx, err := c.nativeJSON.beginPreparedPooled(c.name)
	if err != nil {
		return nil, false, err
	}
	return c.finishPreparedNativeUpdateBatchWithJournalDst(tx, items, mode, bsonItems, retry, journal, resultDst)
}

// The caller owns the producer admission; this finisher owns the original
// prepared transaction through its checked Close and completion invalidation.
func (c *Collection) finishPreparedNativeUpdateBatchWithJournal(tx *NativeJSONTxn, items []UpdateBatchItem, mode updateBatchMode, bsonItems []BSONSetUpdateBatchItem, retry *nativeBSONSetRetry, journal *nativeOperationJournal) (results []UpdateBatchResult, complete bool, resultErr error) {
	return c.finishPreparedNativeUpdateBatchWithJournalDst(tx, items, mode, bsonItems, retry, journal, nil)
}

func (c *Collection) finishPreparedNativeUpdateBatchWithJournalDst(tx *NativeJSONTxn, items []UpdateBatchItem, mode updateBatchMode, bsonItems []BSONSetUpdateBatchItem, retry *nativeBSONSetRetry, journal *nativeOperationJournal, resultDst []UpdateBatchResult) (results []UpdateBatchResult, complete bool, resultErr error) {
	return c.finishPreparedNativeUpdateBatchWithJournalDstChangeStream(tx, items, mode, bsonItems, retry, journal, resultDst, "", nil, nil)
}

func (c *Collection) finishPreparedNativeUpdateBatchWithJournalDstChangeStream(tx *NativeJSONTxn, items []UpdateBatchItem, mode updateBatchMode, bsonItems []BSONSetUpdateBatchItem, retry *nativeBSONSetRetry, journal *nativeOperationJournal, resultDst []UpdateBatchResult, singleChangeOp ChangeOperationType, singleReplaceDoc []byte, coalesced []*nativeUpdateCommitItem) (results []UpdateBatchResult, complete bool, resultErr error) {
	var err error
	defer func() {
		closeErr := tx.releasePooled()
		if closeErr != nil && retry != nil {
			retry.rowConflict = false
		}
		resultErr = errors.Join(resultErr, closeErr)
		if resultErr != nil && journal != nil {
			journal.completion = journal.completion.WithoutSuccess()
		}
	}()
	count := len(items)
	if bsonItems != nil {
		count = len(bsonItems)
	}
	g := tx.binding(c.name)
	if journal != nil {
		journal.selectCapturedBSON(g.probe.meta)
	}
	if retry != nil {
		if retry.incarnation == 0 {
			retry.incarnation, retry.start = g.incarnation, tx.core.LogicalSequence()
		} else {
			if retry.incarnation != g.incarnation {
				return nil, false, backenddb.ErrConcurrentModification
			}
			if err := tx.core.CheckNativeRetryCatalog(retry.start, tx.dependencies[0].Key); err != nil {
				return nil, false, err
			}
		}
	}
	primaryOnlyBSONSet := bsonItems != nil &&
		nativeBSONSetMeta(&g.probe.meta) &&
		g.probe.meta.Options.ColumnSidecars == nil &&
		g.probe.meta.Options.RowSchema == nil &&
		len(g.probe.meta.TextIndexes) == 0 &&
		len(g.probe.meta.VectorIndexes) == 0 &&
		g.typed == nil &&
		g.projection == nil &&
		len(g.templateRecords) == 0 &&
		!bsonSetFieldsMayTouchAnyIndexPtr(&g.probe.meta, bsonItems)
	skipOpeningClone := false
	if primaryOnlyBSONSet && !(mode == updateBatchModeNoSecondaryUniqueIndexes && collectionMetaPtrHasSecondaryUniqueIndex(&g.probe.meta)) {
		if len(bsonItems) == 0 {
			return nil, true, nil
		}
		skipOpeningClone = len(bsonItems) > 1 && !c.manager.changeStreamEnabled() && !c.RLSEnabled()
		results, err = tx.updatePrimaryOnlyBSONSetBatchIntoDstWithOptions("", bsonItems, resultDst, skipOpeningClone)
	} else {
		var bsonMatchUnmatched []bool
		if bsonItems != nil {
			items, bsonMatchUnmatched, err = tx.prepareNativeBSONSetItemsWithMatch(c.name, bsonItems)
			if err != nil {
				return nil, false, err
			}
		}
		if len(items) == 0 {
			return nil, true, nil
		}
		if mode == updateBatchModeNoSecondaryUniqueIndexes && collectionMetaPtrHasSecondaryUniqueIndex(&g.probe.meta) {
			if err = tx.admitRowControls(g, count); err != nil {
				return nil, false, err
			}
			for _, item := range items {
				if err = tx.admitRowDocument(g, item.DocumentID, nil); err != nil {
					return nil, false, err
				}
			}
			if _, err = prepareUpdateBatchItems(items); err != nil {
				return nil, false, err
			}
			return make([]UpdateBatchResult, count), false, nil
		}
		results, err = tx.UpdateBatch(items)
		if err == nil && len(bsonMatchUnmatched) != 0 {
			for i, skip := range bsonMatchUnmatched {
				if skip && i < len(results) {
					results[i].Matched = false
				}
			}
		}
	}
	if err != nil {
		return nil, false, err
	}
	if !primaryOnlyBSONSet && mode == updateBatchModeNoSecondaryUniqueIndexChanges && collectionMetaPtrHasSecondaryUniqueIndex(&g.probe.meta) && len(tx.members) != 0 &&
		(bsonItems == nil || g.typed != nil || bsonSetFieldsMayTouchSecondaryUniqueIndex(g.probe.meta, bsonItems)) {
		tx.mu.Lock()
		if g.typed != nil {
			var mutations []memtable.COWMutation
			mutations, err = tx.nativeTypedFinalMutations(g)
			if err == nil {
				_, _, _, err = nativeTypedIndexFinalPlanMode(g.probe.meta, mutations, g.typed, func(id []byte) ([]byte, error) { return tx.typedOpeningIndexState(g, id) }, func(n uint64) error { return tx.admitStage(g, n) }, mode)
			}
		} else {
			var (
				opts     collectionOptions
				changed  []preparedBatchUpdate
				runtimes []indexRuntime
			)
			opts, changed, runtimes, err = resolveNativeJSONFinalRowsWithSchema(g.name, g.probe.collection.schema, g.probe.meta, &g.rows, func(n uint64) error { return tx.admitStage(g, n) }, func(doc []byte) error { return tx.prepareValidation(g, doc) }, mode, g.templates)
			if err == nil {
				g.resolvedFinal = nativeJSONResolvedFinalRows{
					valid:    true,
					options:  opts,
					changed:  changed,
					runtimes: runtimes,
				}
			}
		}
		tx.mu.Unlock()
		if errors.Is(err, errUpdateBatchChangesSecondaryUniqueIndex) {
			clear(results)
			return results, false, nil
		}
		if err != nil {
			return nil, false, err
		}
	}
	if len(tx.members) != 0 {
		tx.structuredBSONUpdate = bsonItems != nil
		csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
		defer c.manager.exitChangeStreamCommit(csExclusive)
		if csCaptured && skipOpeningClone {
			// A change stream activated concurrently after we elided row.opening
			// cloning; retry before committing so full PriorDocument pre-images
			// are preserved for the change event.
			return nil, false, backenddb.ErrConcurrentModification
		}
		var csDrafts []changeEventDraft
		if csCaptured {
			if bsonItems != nil {
				csDrafts = c.buildBSONSetBatchChangeEvents(g, bsonItems, results)
			} else if len(coalesced) == len(results) && len(coalesced) > 0 {
				format := c.currentDocumentFormat()
				csDrafts = make([]changeEventDraft, 0, len(coalesced))
				for i, it := range coalesced {
					if !results[i].Modified {
						continue
					}
					op := it.changeOp
					if op == "" {
						op = ChangeOpUpdate
					}
					priorDoc, updatedDoc := g.changeStreamUpdateDocs(it.id)
					fullDoc := it.replaceDoc
					if len(fullDoc) == 0 {
						fullDoc = bytes.Clone(updatedDoc)
					}
					var priorForOp []byte
					if op == ChangeOpUpdate {
						priorForOp = bytes.Clone(priorDoc)
					}
					csDrafts = append(csDrafts, changeEventDraft{
						op:             op,
						collection:     c.name,
						docID:          it.id,
						fullDocument:   fullDoc,
						priorDocument:  priorForOp,
						documentFormat: format,
					})
				}
			} else if singleChangeOp != "" && len(items) == 1 && len(results) == 1 && results[0].Modified {
				priorDoc, updatedDoc := g.changeStreamUpdateDocs(items[0].DocumentID)
				fullDoc := singleReplaceDoc
				if len(fullDoc) == 0 {
					fullDoc = bytes.Clone(updatedDoc)
				}
				var priorForOp []byte
				if singleChangeOp == ChangeOpUpdate {
					priorForOp = bytes.Clone(priorDoc)
				}
				csDrafts = []changeEventDraft{{
					op:             singleChangeOp,
					collection:     c.name,
					docID:          items[0].DocumentID,
					fullDocument:   fullDoc,
					priorDocument:  priorForOp,
					documentFormat: c.currentDocumentFormat(),
				}}
			} else if items != nil {
				csDrafts = c.buildUpdateBatchChangeEvents(g, items, results)
			}
		}
		err = tx.commitNativePlanWithJournal(false, nil, false, nil, nil, retry, nil, journal)
		accepted := err == nil || (journal != nil && journal.completion.Installed()) || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)
		if accepted && len(csDrafts) > 0 {
			c.manager.emitChangeEvents(csDrafts)
		}
		if err != nil {
			if journal != nil && journal.completion.Installed() {
				return results, true, err
			}
			return nil, false, err
		}
	}

	return results, true, nil
}

func bsonSetFieldTouchesIndexPath(fieldKey, indexPath string) bool {
	if fieldKey == "" || indexPath == "" {
		return true
	}
	if indexPath == fieldKey {
		return true
	}
	if len(indexPath) > len(fieldKey) && indexPath[len(fieldKey)] == '.' && indexPath[:len(fieldKey)] == fieldKey {
		return true
	}
	return len(fieldKey) > len(indexPath) && fieldKey[len(indexPath)] == '.' && fieldKey[:len(indexPath)] == indexPath
}

func fieldPathTouchesIndexPath(fieldKey, indexPath string) bool {
	if fieldKey == "" || indexPath == "" {
		return true
	}
	if strings.ContainsAny(fieldKey, "*\\") || strings.ContainsAny(indexPath, "*\\") {
		return true
	}
	return bsonSetFieldTouchesIndexPath(fieldKey, indexPath)
}

func metaSupportsPrimaryOnlyNonIndexedUpdate(meta *CollectionMeta) bool {
	if meta == nil {
		return false
	}
	if nativeTypedMeta(*meta) || nativeOrdinaryColumnGraphMeta(*meta) || meta.Options.ColumnSidecars != nil || meta.Options.RowSchema != nil {
		return false
	}
	if len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 {
		return false
	}
	return true
}

func fieldPathMayTouchAnyIndex(meta *CollectionMeta, fieldPath string) bool {
	if fieldPath == "" || !utf8.ValidString(fieldPath) || strings.ContainsAny(fieldPath, "*\\") {
		return true
	}
	for i := range meta.Indexes {
		idx := &meta.Indexes[i]
		if idx.PartialFilter != nil {
			for j := range idx.PartialFilter.Conditions {
				if fieldPathTouchesIndexPath(fieldPath, idx.PartialFilter.Conditions[j].Field) {
					return true
				}
			}
		}
		if len(idx.Components) == 0 {
			if idx.Field == "" || fieldPathTouchesIndexPath(fieldPath, idx.Field) {
				return true
			}
			continue
		}
		for j := range idx.Components {
			if idx.Components[j].Field == "" || fieldPathTouchesIndexPath(fieldPath, idx.Components[j].Field) {
				return true
			}
		}
	}
	return false
}

func documentMutationMayTouchAnyIndex(meta *CollectionMeta, mut DocumentMutation) bool {
	if !metaSupportsPrimaryOnlyNonIndexedUpdate(meta) {
		return true
	}
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == FieldOpSetOnInsert {
			continue
		}
		if fieldPathMayTouchAnyIndex(meta, op.Path) {
			return true
		}
		if op.Op == FieldOpRename && fieldPathMayTouchAnyIndex(meta, op.TargetPath) {
			return true
		}
	}
	return false
}

func jsonMutationItemsMayTouchAnyIndex(meta *CollectionMeta, items []JSONMutationBatchItem) bool {
	if !metaSupportsPrimaryOnlyNonIndexedUpdate(meta) {
		return true
	}
	for i := range items {
		if documentMutationMayTouchAnyIndex(meta, items[i].Mutation) {
			return true
		}
	}
	return false
}

// JSONMutationBatchItem targets one JSON document for batch mutation.
type JSONMutationBatchItem struct {
	DocumentID []byte
	Mutation   DocumentMutation
}

func (t *NativeJSONTxn) setPrimaryOnlyNativePlan(g *nativeJSONTxnBinding) (bool, error) {
	if g == nil || g.plan != nil || g.resolvedFinal.valid || g.typed != nil || g.projection != nil || len(g.templateRecords) != 0 {
		return false, nil
	}
	if !metaSupportsPrimaryOnlyNonIndexedUpdate(&g.probe.meta) {
		return false, nil
	}
	n := 0
	for i := range g.rows.rows {
		row := &g.rows.rows[i]
		if row.opening == nil && row.current == nil {
			continue
		}
		if row.opening == nil || row.current == nil {
			return false, nil
		}
		n++
	}
	if n == 0 {
		return false, nil
	}
	opts, err := collectionPlannerOptions(g.probe.meta)
	if err != nil {
		return false, err
	}
	mutSize := uint64(unsafe.Sizeof(memtable.COWMutation{}))
	effSize := uint64(unsafe.Sizeof(txnhistory.Effect{}))
	if uint64(n) > ^uint64(0)/mutSize || uint64(n) > ^uint64(0)/effSize {
		return false, memtable.ErrCOWCapacity
	}
	charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeJSONLogicalInsert{})))
	mutCharge := memtable.COWAllocationCharge(uint64(n) * mutSize)
	effCharge := memtable.COWAllocationCharge(uint64(n) * effSize)
	if mutCharge > ^uint64(0)-charge || effCharge > ^uint64(0)-charge-mutCharge {
		return false, memtable.ErrCOWCapacity
	}
	if err = t.admitStage(g, charge+mutCharge+effCharge); err != nil {
		return false, err
	}
	var (
		mutations []memtable.COWMutation
		effects   []txnhistory.Effect
		plan      *nativeJSONLogicalInsert
	)
	plan = &g.singlePlan
	if n == 1 {
		mutations = g.singleMutation[:1]
		effects = g.singleEffect[:1]
	} else {
		mutations = t.allocBatchMutations(n)
		effects = t.allocBatchEffects(n)
	}
	primaryNS := g.namespace()
	j := 0
	for i := range g.rows.rows {
		row := &g.rows.rows[i]
		if row.opening == nil && row.current == nil {
			continue
		}
		mutations[j] = memtable.COWMutation{Key: row.id, Value: row.current, Flags: node.FlagInline}
		effects[j] = txnhistory.Effect{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: row.id}
		j++
	}
	*plan = nativeJSONLogicalInsert{
		name:          g.name,
		incarnation:   g.incarnation,
		bootstrap:     t.imported,
		custody:       t.custody,
		primaryPolicy: opts.dataStoragePolicy,
		mutations:     mutations,
	}
	g.plan = plan
	g.effects = effects
	return true, nil
}

func (t *NativeJSONTxn) updatePrimaryOnlyJSONMutationBatchIntoDst(name string, items []JSONMutationBatchItem, resultDst []UpdateBatchResult) (result []UpdateBatchResult, resultErr error) {
	if t == nil {
		return nil, backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return nil, backenddb.ErrClosed
	}
	if t.failure != nil {
		return nil, t.failure
	}
	defer func() {
		if resultErr != nil {
			t.failure = resultErr
		}
	}()
	g := t.binding(name)
	if g == nil || normalizedDocumentFormat(g.probe.meta.Options.DocumentFormat) != DocumentFormatJSON {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if len(items) == 0 {
		return nil, nil
	}
	var docIDCharge uint64
	for i := range items {
		ids := memtable.COWAllocationCharge(uint64(len(items[i].DocumentID)))
		if ids > (^uint64(0)-docIDCharge)/2 {
			return nil, memtable.ErrCOWCapacity
		}
		docIDCharge += 2 * ids
	}
	if err := t.admitRowControlsAndExtra(g, len(items), docIDCharge); err != nil {
		return nil, err
	}
	g.resolvedFinal = nativeJSONResolvedFinalRows{}
	g.primaryOnlyBSONSet = false

	if cap(resultDst) >= len(items) {
		result = resultDst[:len(items)]
		clear(result)
	} else {
		result = make([]UpdateBatchResult, len(items))
	}
	var inlineDocs [64]commitlog.CollectionDocument
	var docs []commitlog.CollectionDocument
	if len(items) <= len(inlineDocs) {
		docs = inlineDocs[:0]
	} else {
		docs = make([]commitlog.CollectionDocument, 0, len(items))
	}

	for i := range items {
		row, err := t.touchNativeRowWithOptions(g, items[i].DocumentID, false, true)
		if err != nil {
			return nil, err
		}
		if row == nil || row.current == nil {
			continue
		}
		result[i].Matched = true
		updated, modified, err := applyDocumentMutationJSON(row.current, items[i].Mutation)
		if err != nil {
			return nil, updateBatchItemError(i, err)
		}
		if !modified {
			continue
		}
		if len(updated) == 0 {
			return nil, updateBatchItemError(i, errors.New("changed replacement document cannot be empty"))
		}
		if err := t.admitRowDocument(g, row.id, updated); err != nil {
			return nil, err
		}
		row.current = updated
		row.currentExclusive = false
		row.currentState = nil
		result[i].Modified = true
		docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: row.current})
	}
	if len(docs) == 0 {
		return result, nil
	}
	var payload []byte
	if t.db == nil || t.db.CommandWALEnabled() || !t.pooled || t.rawStaged || len(t.members) != 0 {
		if err := t.admitMemberPayload(g, docs, nil); err != nil {
			return nil, err
		}
		var err error
		if t.pooled && !t.rawStaged && len(t.members) == 0 {
			payload, err = commitlog.EncodeCollectionUpdateBatchByIDPayloadTo(t.updatePayloadBuf[:0], g.name, docs)
			if err != nil {
				return nil, err
			}
			t.updatePayloadBuf = payload
			if len(payload) >= 4096 {
				t.precomputedPayloadCRC = commitlog.ChecksumCommandPayload(payload)
				t.hasPrecomputedPayloadCRC = true
			}
		} else {
			payload, err = commitlog.EncodeCollectionUpdateBatchByIDPayload(g.name, docs)
			if err != nil {
				return nil, err
			}
		}
	}
	if err := t.appendNativeMember(g, commitlog.CommandKindCollectionUpdateBatchByID, commitlog.PayloadFormatCollectionUpdateBatchByIDV1, payload); err != nil {
		return nil, err
	}
	if _, err := t.setPrimaryOnlyNativePlan(g); err != nil {
		return nil, err
	}
	return result, nil
}

func (c *Collection) nativeUpdateJSONMutation(id []byte, mut DocumentMutation) (bool, bool, error) {
	var lastErr error
	for attempt := 0; attempt < maxCollectionMutationRetries; attempt++ {
		if c.manager.isClosing() {
			return false, false, backenddb.ErrClosed
		}
		matched, modified, eligible, err := c.nativeUpdateJSONMutationOnce(id, mut)
		if !eligible {
			return c.Update(id, func(current []byte) ([]byte, bool, error) {
				return applyDocumentMutationJSON(current, mut)
			})
		}
		if nativeSingleMutationRetryable(err) {
			lastErr = err
			waitBeforeCollectionMutationRetry(attempt)
			continue
		}
		if err != nil {
			var itemErr *UpdateBatchItemError
			if errors.As(err, &itemErr) && itemErr.Index == 0 {
				err = itemErr.Err
			}
			return false, false, err
		}
		return matched, modified, nil
	}
	return false, false, collectionMutationRetryExhausted(lastErr)
}

func (c *Collection) nativeUpdateJSONMutationOnce(id []byte, mut DocumentMutation) (matched, modified, eligible bool, resultErr error) {
	lockVector, _, err := c.prepareNativeProducerMutationLock()
	if err != nil {
		return false, false, true, err
	}
	defer lockVector.unlock()
	tx, err := c.nativeJSON.beginPreparedPooled(c.name)
	if err != nil {
		return false, false, true, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, tx.releasePooled())
	}()
	g := tx.binding(c.name)
	if g == nil ||
		normalizedDocumentFormat(g.probe.meta.Options.DocumentFormat) != DocumentFormatJSON ||
		g.typed != nil ||
		g.projection != nil ||
		len(g.templateRecords) != 0 ||
		documentMutationMayTouchAnyIndex(&g.probe.meta, mut) {
		return false, false, false, nil
	}
	var itemBuf [1]JSONMutationBatchItem
	itemBuf[0] = JSONMutationBatchItem{DocumentID: id, Mutation: mut}
	var resBuf [1]UpdateBatchResult
	results, err := tx.updatePrimaryOnlyJSONMutationBatchIntoDst(c.name, itemBuf[:], resBuf[:0])
	if err != nil {
		return false, false, true, err
	}
	if len(tx.members) != 0 {
		csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
		defer c.manager.exitChangeStreamCommit(csExclusive)
		var csPriorDoc, csFullDoc []byte
		if csCaptured && len(results) == 1 && results[0].Modified {
			priorDoc, updatedDoc := g.changeStreamUpdateDocs(id)
			csPriorDoc = bytes.Clone(priorDoc)
			csFullDoc = bytes.Clone(updatedDoc)
		}
		err = tx.commitNativePlanWithJournal(false, nil, false, nil, nil, nil, nil, nil)
		accepted := err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)
		if accepted && csCaptured && len(results) == 1 && results[0].Modified {
			c.manager.emitChangeEventWithPrior(ChangeOpUpdate, c.name, id, csPriorDoc, csFullDoc, DocumentFormatJSON)
		}
		if err != nil {
			return false, false, true, err
		}
	}
	if len(results) != 1 {
		return false, false, true, nil
	}
	return results[0].Matched, results[0].Modified, true, nil
}

// UpdateJSONMutationBatchIfNoSecondaryUniqueIndexChanges applies a batch of
// DocumentMutation updates to a JSON collection, taking the primary-only fast
// path when no mutated field touches any secondary/unique/text/vector index.
func (c *Collection) UpdateJSONMutationBatchIfNoSecondaryUniqueIndexChanges(items []JSONMutationBatchItem) (results []UpdateBatchResult, complete bool, resultErr error) {
	if c == nil {
		return nil, false, errCollectionNil
	}
	if c.RLSEnabled() {
		return nil, false, ErrRLSMissingPrincipal
	}
	if len(items) == 0 {
		return nil, true, nil
	}
	for i := range items {
		if len(items[i].DocumentID) == 0 {
			return nil, false, updateBatchItemError(i, errors.New("collections: document id cannot be empty"))
		}
		if err := items[i].Mutation.Validate(); err != nil {
			return nil, false, updateBatchItemError(i, err)
		}
	}
	if len(items) > 1 {
		if len(items) <= 8 {
			for i := 0; i < len(items); i++ {
				for j := i + 1; j < len(items); j++ {
					if bytes.Equal(items[i].DocumentID, items[j].DocumentID) {
						return nil, false, ErrDuplicateDocumentID
					}
				}
			}
		} else {
			seen := make(map[string]struct{}, len(items))
			for i := range items {
				k := string(items[i].DocumentID)
				if _, dup := seen[k]; dup {
					return nil, false, ErrDuplicateDocumentID
				}
				seen[k] = struct{}{}
			}
		}
	}
	if c.nativeJSON == nil {
		fallback := make([]UpdateBatchItem, len(items))
		for i := range items {
			mut := items[i].Mutation
			fallback[i] = UpdateBatchItem{
				DocumentID: items[i].DocumentID,
				Update: func(current []byte) ([]byte, bool, error) {
					return applyDocumentMutationJSON(current, mut)
				},
			}
		}
		return c.UpdateBatchIfNoSecondaryUniqueIndexChanges(fallback)
	}
	if c.manager.isClosing() {
		return nil, false, backenddb.ErrClosed
	}
	lockVector, _, err := c.prepareNativeProducerMutationLock()
	if err != nil {
		return nil, false, err
	}
	defer lockVector.unlock()
	tx, err := c.nativeJSON.beginPreparedPooled(c.name)
	if err != nil {
		return nil, false, err
	}
	g := tx.binding(c.name)
	primaryOnly := g != nil &&
		normalizedDocumentFormat(g.probe.meta.Options.DocumentFormat) == DocumentFormatJSON &&
		g.typed == nil &&
		g.projection == nil &&
		len(g.templateRecords) == 0 &&
		!jsonMutationItemsMayTouchAnyIndex(&g.probe.meta, items)
	if !primaryOnly {
		fallback := make([]UpdateBatchItem, len(items))
		for i := range items {
			mut := items[i].Mutation
			fallback[i] = UpdateBatchItem{
				DocumentID: items[i].DocumentID,
				Update: func(current []byte) ([]byte, bool, error) {
					return applyDocumentMutationJSON(current, mut)
				},
			}
		}
		return c.finishPreparedNativeUpdateBatchWithJournalDst(tx, fallback, updateBatchModeNoSecondaryUniqueIndexChanges, nil, nil, nil, nil)
	}
	defer func() {
		resultErr = errors.Join(resultErr, tx.releasePooled())
	}()
	results, err = tx.updatePrimaryOnlyJSONMutationBatchIntoDst(c.name, items, nil)
	if err != nil {
		return nil, false, err
	}
	if len(tx.members) != 0 {
		csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
		defer c.manager.exitChangeStreamCommit(csExclusive)
		var csDrafts []changeEventDraft
		if csCaptured {
			csDrafts = make([]changeEventDraft, 0, len(items))
			for i := range items {
				if !results[i].Modified {
					continue
				}
				priorDoc, updatedDoc := g.changeStreamUpdateDocs(items[i].DocumentID)
				csDrafts = append(csDrafts, changeEventDraft{
					op:             ChangeOpUpdate,
					collection:     c.name,
					docID:          items[i].DocumentID,
					fullDocument:   bytes.Clone(updatedDoc),
					priorDocument:  bytes.Clone(priorDoc),
					documentFormat: DocumentFormatJSON,
				})
			}
		}
		err = tx.commitNativePlanWithJournal(false, nil, false, nil, nil, nil, nil, nil)
		accepted := err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)
		if accepted && len(csDrafts) > 0 {
			c.manager.emitChangeEvents(csDrafts)
		}
		if err != nil {
			return nil, false, err
		}
	}
	return results, true, nil
}

func bsonSetFieldsMayTouchAnyIndex(meta CollectionMeta, items []BSONSetUpdateBatchItem) bool {
	return bsonSetFieldsMayTouchAnyIndexPtr(&meta, items)
}

func bsonSetFieldsMayTouchAnyIndexPtr(meta *CollectionMeta, items []BSONSetUpdateBatchItem) bool {
	if !nativeBSONSetMeta(meta) || len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 {
		return true
	}
	var (
		prevFieldsPtr *BSONSetField
		prevFieldsLen int
		hasPrevFields bool
	)
	for i := range items {
		fields := items[i].effectiveFields()
		fieldsPtr := unsafe.SliceData(fields)
		if hasPrevFields && len(fields) == prevFieldsLen && fieldsPtr == prevFieldsPtr {
			continue
		}
		for _, field := range fields {
			if field.Key == "" {
				return true
			}
			for _, idx := range meta.Indexes {
				if idx.PartialFilter != nil {
					for _, cond := range idx.PartialFilter.Conditions {
						if bsonSetFieldTouchesIndexPath(field.Key, cond.Field) {
							return true
						}
					}
				}
				if len(idx.Components) == 0 {
					if bsonSetFieldTouchesIndexPath(field.Key, idx.Field) {
						return true
					}
					continue
				}
				for _, component := range idx.Components {
					if bsonSetFieldTouchesIndexPath(field.Key, component.Field) {
						return true
					}
				}
			}
		}
		prevFieldsPtr = fieldsPtr
		prevFieldsLen = len(fields)
		hasPrevFields = true
	}
	return false
}

func collectionMetaPtrHasSecondaryUniqueIndex(meta *CollectionMeta) bool {
	for i := range meta.Indexes {
		if meta.Indexes[i].Unique {
			return true
		}
	}
	return false
}

func bsonSetFieldsMayTouchSecondaryUniqueIndex(meta CollectionMeta, items []BSONSetUpdateBatchItem) bool {
	for _, idx := range meta.Indexes {
		if !idx.Unique {
			continue
		}
		for _, item := range items {
			for _, field := range item.effectiveFields() {
				if idx.PartialFilter != nil {
					for _, cond := range idx.PartialFilter.Conditions {
						if bsonSetFieldTouchesIndexPath(field.Key, cond.Field) {
							return true
						}
					}
				}
				if len(idx.Components) == 0 {
					if bsonSetFieldTouchesIndexPath(field.Key, idx.Field) {
						return true
					}
					continue
				}
				for _, component := range idx.Components {
					if bsonSetFieldTouchesIndexPath(field.Key, component.Field) {
						return true
					}
				}
			}
		}
	}
	return false
}
func (c *Collection) nativeDeleteBatch(ids [][]byte) (count int, resultErr error) {
	if c.manager.isClosing() {
		return 0, backenddb.ErrClosed
	}
	if len(ids) == 0 {
		return 0, nil
	}
	unlockVector, _, err := c.prepareNativeProducerMutation()
	if err != nil {
		return 0, err
	}
	defer unlockVector()
	tx, err := c.nativeJSON.beginPreparedPooled(c.name)
	if err != nil {
		return 0, err
	}
	defer func() { resultErr = errors.Join(resultErr, tx.releasePooled()) }()
	count, err = tx.DeleteBatch(ids)
	if err != nil {
		return 0, err
	}
	if len(tx.members) == 0 {
		return 0, nil
	}
	csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
	defer c.manager.exitChangeStreamCommit(csExclusive)
	var deletedIDs [][]byte
	if count > 0 && csCaptured && tx.members[0].PayloadFormat == commitlog.PayloadFormatCollectionDeleteBatchByIDV1 {
		if decoded, decErr := commitlog.DecodeCollectionDeleteBatchByIDPayload(tx.members[0].Payload); decErr == nil {
			deletedIDs = decoded.IDs
		}
	}
	err = tx.Commit()
	if (err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)) && len(deletedIDs) > 0 {
		c.emitDeleteBatchChangeEvents(deletedIDs)
	}
	if err != nil {
		return 0, err
	}

	return count, nil
}

func (c *Collection) nativeDeleteBatchIf(ids [][]byte, predicate func([]byte) (bool, error)) (int, error) {
	if predicate == nil {
		return c.nativeDeleteBatch(ids)
	}
	var lastErr error
	for attempt := 0; attempt < maxCollectionMutationRetries; attempt++ {
		deleted, err := c.nativeDeleteBatchIfOnce(ids, predicate)
		if !nativeSingleMutationRetryable(err) {
			return deleted, err
		}
		lastErr = err
		waitBeforeCollectionMutationRetry(attempt)
	}
	return 0, collectionMutationRetryExhausted(lastErr)
}

func (c *Collection) nativeDeleteBatchIfOnce(ids [][]byte, predicate func([]byte) (bool, error)) (count int, resultErr error) {
	if c.manager.isClosing() {
		return 0, backenddb.ErrClosed
	}
	for i, id := range ids {
		if len(id) == 0 {
			return 0, fmt.Errorf("collections: document id cannot be empty at index %d", i)
		}
	}
	if len(ids) == 0 {
		return 0, nil
	}
	seen := make(map[string]struct{}, len(ids))
	for i, id := range ids {
		key := string(id)
		if _, ok := seen[key]; ok {
			return 0, fmt.Errorf("%w at index %d", ErrDuplicateDocumentID, i)
		}
		seen[key] = struct{}{}
	}
	unlockVector, _, err := c.prepareNativeProducerMutation()
	if err != nil {
		return 0, err
	}
	defer unlockVector()
	tx, err := c.nativeJSON.beginPreparedPooled(c.name)
	if err != nil {
		return 0, err
	}
	defer func() { resultErr = errors.Join(resultErr, tx.releasePooled()) }()
	capturePrior := c.RLSEnabled() && c.manager.changeStreamEnabled()
	var priorDocs map[string][]byte
	if capturePrior {
		priorDocs = make(map[string][]byte, len(ids))
	}
	for _, id := range ids {
		current, err := tx.Get(id)
		if errors.Is(err, tree.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return 0, err
		}
		accepted, err := predicate(current)
		if err != nil {
			return 0, err
		}
		if !accepted {
			return 0, ErrNotFound
		}
		if capturePrior {
			priorDocs[string(id)] = bytes.Clone(current)
		}
	}
	count, err = tx.DeleteBatch(ids)
	if err != nil {
		return 0, err
	}
	if len(tx.members) == 0 {
		return 0, nil
	}
	csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
	defer c.manager.exitChangeStreamCommit(csExclusive)
	var deletedIDs [][]byte
	if count > 0 && csCaptured && tx.members[0].PayloadFormat == commitlog.PayloadFormatCollectionDeleteBatchByIDV1 {
		if decoded, decErr := commitlog.DecodeCollectionDeleteBatchByIDPayload(tx.members[0].Payload); decErr == nil {
			deletedIDs = decoded.IDs
		}
	}
	err = tx.Commit()
	if (err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)) && len(deletedIDs) > 0 {
		if capturePrior {
			fmtID := c.currentDocumentFormat()
			for _, id := range deletedIDs {
				c.manager.emitChangeEventWithPrior(ChangeOpDelete, c.name, id, priorDocs[string(id)], nil, fmtID)
			}
		} else {
			c.emitDeleteBatchChangeEvents(deletedIDs)
		}
	}
	if err != nil {
		return 0, err
	}
	return count, nil
}

// The existing immutable primary/secondary builders are reused here. Index-state
// uses exactly the same per-item encoder as the physical planner. Tombstones
// represent the empty final document; no second mutable collection engine runs.
func buildNativeCRUDFinalPlan(name string, opts collectionOptions, runtimes []indexRuntime, changed []preparedBatchUpdate, stateEntries, roots int) (*directBufferedInsertPlan, error) {
	return buildNativeCRUDFinalPlanWithRootNames(name, "", "", opts, runtimes, changed, stateEntries, roots)
}

func buildNativeCRUDFinalPlanWithRootNames(name, primaryRootName, indexStateRootName string, opts collectionOptions, runtimes []indexRuntime, changed []preparedBatchUpdate, stateEntries, roots int) (*directBufferedInsertPlan, error) {
	primary := buildDirectBufferedPrimaryRootEntries(changed, nil)
	for i := range primary {
		if changed[i].document == nil {
			primary[i].value = nil
			primary[i].flags = node.FlagTombstone
		}
	}
	secondary, _, err := buildDirectBufferedSecondaryRootPlans(name, runtimes, changed, nil)
	if err != nil {
		return nil, err
	}
	if primaryRootName == "" {
		primaryRootName = collectionPrimaryRootName(name)
	}
	if indexStateRootName == "" {
		indexStateRootName = collectionIndexStateRootName(name)
	}
	plan := &directBufferedInsertPlan{
		primaryRootName: primaryRootName, indexStateRootName: indexStateRootName,
		primaryEntries: primary, secondaryRootPlans: secondary,
		indexStateEntries: make([]directBufferedRootEntry, 0, stateEntries),
		rootNames:         make([]string, 0, roots), policies: make([]backenddb.OrderedRootStoragePolicy, 0, roots),
	}
	plan.rootNames = append(plan.rootNames, plan.primaryRootName)
	plan.policies = append(plan.policies, opts.dataStoragePolicy)
	if len(runtimes) > 0 && persistIndexStateForOptions(opts) {
		for _, item := range changed {
			if !item.indexStateChanged {
				continue
			}
			entry, err := batchUpdateIndexStateEntry(item, runtimes)
			if err != nil {
				return nil, err
			}
			plan.indexStateEntries = append(plan.indexStateEntries, entry)
		}
		if len(plan.indexStateEntries) > 0 {
			plan.rootNames = append(plan.rootNames, plan.indexStateRootName)
			plan.policies = append(plan.policies, opts.indexStateStoragePolicy)
		}
	}
	for _, run := range secondary {
		plan.rootNames = append(plan.rootNames, run.rootName)
		plan.policies = append(plan.policies, runtimes[run.runtimeIdx].def.storagePolicy)
	}
	if !directBufferedRootEntriesSorted(plan.primaryEntries) {
		slices.SortFunc(plan.primaryEntries, func(a, b directBufferedRootEntry) int { return bytes.Compare(a.key, b.key) })
	}
	if !directBufferedRootEntriesSorted(plan.indexStateEntries) {
		slices.SortFunc(plan.indexStateEntries, func(a, b directBufferedRootEntry) int { return bytes.Compare(a.key, b.key) })
	}
	for i := range plan.secondaryRootPlans {
		rows := plan.secondaryRootPlans[i].entries
		if plan.secondaryRootPlans[i].deletes == 0 {
			// Pure insert runs contain zero tombstones; every (encodedValue || docID)
			// entry has tombstone=false so unstable in-place sorting preserves exact
			// semantics while avoiding symMerge overhead.
			if !directBufferedSecondaryRootEntriesSorted(rows) {
				sortDirectBufferedSecondaryRootEntriesPureInsert(rows)
			}
			continue
		}
		// The maintained builder emits deletes before sets. Overlapping old/new
		// multikey memberships therefore have equal keys whose final set must
		// remain last when the native writer applies the sorted mutations.
		slices.SortStableFunc(rows, compareDirectBufferedSecondaryRootEntries)
	}
	return plan, nil
}

func directBufferedRootEntriesSorted(rows []directBufferedRootEntry) bool {
	for i := 1; i < len(rows); i++ {
		if bytes.Compare(rows[i-1].key, rows[i].key) > 0 {
			return false
		}
	}
	return true
}

func directBufferedSecondaryRootEntriesSorted(rows []directBufferedSecondaryRootEntry) bool {
	for i := 1; i < len(rows); i++ {
		if compareDirectBufferedSecondaryRootEntries(rows[i-1], rows[i]) > 0 {
			return false
		}
	}
	return true
}

func compareDirectBufferedSecondaryRootEntries(a, b directBufferedSecondaryRootEntry) int {
	return compareBytesFrom(a.key, b.key, 0)
}

func compareBytesFrom(ak, bk []byte, depth int) int {
	if depth < len(ak) && depth < len(bk) {
		aRem := ak[depth:]
		bRem := bk[depth:]
		if len(aRem) >= 8 && len(bRem) >= 8 {
			av := binary.BigEndian.Uint64(aRem[:8])
			bv := binary.BigEndian.Uint64(bRem[:8])
			if av != bv {
				if av < bv {
					return -1
				}
				return 1
			}
			return bytes.Compare(aRem[8:], bRem[8:])
		}
		if aRem[0] != bRem[0] {
			if aRem[0] < bRem[0] {
				return -1
			}
			return 1
		}
		return bytes.Compare(aRem, bRem)
	}
	if len(ak) < len(bk) {
		return -1
	}
	if len(ak) > len(bk) {
		return 1
	}
	return 0
}

func sortDirectBufferedSecondaryRootEntriesPureInsert(rows []directBufferedSecondaryRootEntry) {
	if len(rows) <= 1 {
		return
	}
	if len(rows) < 64 {
		insertionSortSecondaryRootEntries(rows, 0)
		return
	}
	msdRadixSortSecondaryRootEntries(rows, 0)
}

func insertionSortSecondaryRootEntries(rows []directBufferedSecondaryRootEntry, depth int) {
	for i := 1; i < len(rows); i++ {
		cur := rows[i]
		j := i - 1
		for j >= 0 && compareBytesFrom(rows[j].key, cur.key, depth) > 0 {
			rows[j+1] = rows[j]
			j--
		}
		rows[j+1] = cur
	}
}

func secondaryEntryRadixBucket(key []byte, depth int) int {
	if depth >= len(key) {
		return 0
	}
	return int(key[depth]) + 1
}

// msdRadixSortSecondaryRootEntries performs an in-place, zero-allocation
// 256-way MSD radix sort (American Flag Sort) with common-prefix skipping.
// Only used for pure-insert secondary runs (deletes == 0).
const secondaryRadixScratchPoolMaxCap = 16384

var secondaryRadixScratchPool = sync.Pool{
	New: func() any {
		s := make([]directBufferedSecondaryRootEntry, 0, 2560)
		return &s
	},
}

func secondaryRootEntriesSortedFrom(rows []directBufferedSecondaryRootEntry, depth int) bool {
	for i := 1; i < len(rows); i++ {
		if compareBytesFrom(rows[i-1].key, rows[i].key, depth) > 0 {
			return false
		}
	}
	return true
}

func msdRadixSortSecondaryRootEntries(rows []directBufferedSecondaryRootEntry, depth int) {
	var scratch []directBufferedSecondaryRootEntry
	var pooled *[]directBufferedSecondaryRootEntry
	if len(rows) > 48 && len(rows) <= secondaryRadixScratchPoolMaxCap {
		pooled = secondaryRadixScratchPool.Get().(*[]directBufferedSecondaryRootEntry)
		if cap(*pooled) < len(rows) {
			scratch = make([]directBufferedSecondaryRootEntry, len(rows))
		} else {
			scratch = (*pooled)[:len(rows)]
		}
		defer func() {
			clear(scratch)
			*pooled = scratch[:0]
			secondaryRadixScratchPool.Put(pooled)
		}()
	}
	msdRadixSortSecondaryRootEntriesWithScratch(rows, scratch, depth)
}

func msdRadixSortSecondaryRootEntriesWithScratch(rows, scratch []directBufferedSecondaryRootEntry, depth int) {
	const (
		smallThreshold = 48
		maxRadixDepth  = 32
	)
	for {
		n := len(rows)
		if n <= smallThreshold {
			insertionSortSecondaryRootEntries(rows, depth)
			return
		}
		// Because bulk insert inputs arrive sorted by _id, stable radix passes
		// leave equal-value buckets already strictly sorted; exit in O(N).
		if depth > 0 && secondaryRootEntriesSortedFrom(rows, depth) {
			return
		}
		if depth >= maxRadixDepth {
			slices.SortFunc(rows, func(a, b directBufferedSecondaryRootEntry) int {
				return compareBytesFrom(a.key, b.key, depth)
			})
			return
		}

		// Jump over multi-byte shared prefixes in one pass instead of running
		// repeated 257-bucket histograms per shared prefix byte.
		k0 := rows[0].key
		km := rows[n/2].key
		kl := rows[n-1].key
		lcp := len(k0)
		if len(km) < lcp {
			lcp = len(km)
		}
		if len(kl) < lcp {
			lcp = len(kl)
		}
		if lcp > maxRadixDepth {
			lcp = maxRadixDepth
		}
		p := depth
		for p < lcp && k0[p] == km[p] && k0[p] == kl[p] {
			p++
		}
		if p > depth {
			for i := 1; i < n-1; i++ {
				ki := rows[i].key
				if len(ki) < p {
					p = len(ki)
				}
				for p > depth && !bytes.Equal(ki[depth:p], k0[depth:p]) {
					for q := depth; q < p; q++ {
						if ki[q] != k0[q] {
							p = q
							break
						}
					}
				}
				if p == depth {
					break
				}
			}
			if p > depth {
				depth = p
				if depth >= maxRadixDepth {
					slices.SortFunc(rows, func(a, b directBufferedSecondaryRootEntry) int {
						return compareBytesFrom(a.key, b.key, depth)
					})
					return
				}
			}
		}

		var counts [257]int
		for i := 0; i < n; i++ {
			counts[secondaryEntryRadixBucket(rows[i].key, depth)]++
		}

		nonEmpty := 0
		sole := -1
		for b := 0; b < 257; b++ {
			if counts[b] != 0 {
				nonEmpty++
				sole = b
				if nonEmpty > 1 {
					break
				}
			}
		}
		if nonEmpty <= 1 {
			if sole <= 0 {
				return
			}
			depth++
			continue
		}

		var starts, ends, next [257]int
		pos := 0
		for b := 0; b < 257; b++ {
			starts[b] = pos
			next[b] = pos
			pos += counts[b]
			ends[b] = pos
		}

		if len(scratch) >= n {
			// Stable out-of-place scatter preserves incoming _id order within
			// equal secondary-key buckets so child buckets exit via O(N) check.
			tmp := scratch[:n]
			for i := 0; i < n; i++ {
				elem := rows[i]
				dst := secondaryEntryRadixBucket(elem.key, depth)
				tmp[next[dst]] = elem
				next[dst]++
			}
			copy(rows, tmp)
		} else {
			// In-place American Flag permutation fallback for oversized batches.
			for b := 0; b < 257; b++ {
				for next[b] < ends[b] {
					idx := next[b]
					elem := rows[idx]
					dst := secondaryEntryRadixBucket(elem.key, depth)
					if dst == b {
						next[b]++
						continue
					}
					for dst != b {
						target := next[dst]
						next[dst] = target + 1
						elem, rows[target] = rows[target], elem
						dst = secondaryEntryRadixBucket(elem.key, depth)
					}
					rows[idx] = elem
					next[b]++
				}
			}
		}

		// Bucket 0 holds keys of length == depth (already equal at this prefix).
		// Recurse on non-trivial buckets 1..256; tail-recurse on the largest to
		// bound stack depth to O(log N).
		largestBucket := -1
		largestSize := 0
		for b := 1; b < 257; b++ {
			sz := ends[b] - starts[b]
			if sz > largestSize {
				largestSize = sz
				largestBucket = b
			}
		}
		for b := 1; b < 257; b++ {
			if b == largestBucket {
				continue
			}
			if ends[b]-starts[b] > 1 {
				var subScratch []directBufferedSecondaryRootEntry
				if len(scratch) >= ends[b] {
					subScratch = scratch[starts[b]:ends[b]]
				}
				msdRadixSortSecondaryRootEntriesWithScratch(rows[starts[b]:ends[b]], subScratch, depth+1)
			}
		}
		if largestSize <= 1 {
			return
		}
		if len(scratch) >= ends[largestBucket] {
			scratch = scratch[starts[largestBucket]:ends[largestBucket]]
		}
		rows = rows[starts[largestBucket]:ends[largestBucket]]
		depth++
	}
}

// Each unique prefix is read from the original captured index domain and is
// recorded in the same history namespace before canonical assignment. A prior
// owner may be replaced only when the maintained whole-batch handoff permits it.
func (t *NativeJSONTxn) checkNativeUpdateUnique(g *nativeJSONTxnBinding, runtimes []indexRuntime, changed []preparedBatchUpdate, replacements batchUniqueReplacementSet) error {
	// Keep escaping cursor storage behind the no-unique boundary. Ordinary
	// no-index/nonunique mutations need no successor cursor at all.
	for _, runtime := range runtimes {
		if runtime.def.unique {
			return t.scanNativeUpdateUnique(g, runtimes, changed, replacements)
		}
	}
	return nil
}

func uniquePrefixEndLen(prefix []byte) int {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			return i + 1
		}
	}
	return 0
}

func (t *NativeJSONTxn) scanNativeUpdateUnique(g *nativeJSONTxnBinding, runtimes []indexRuntime, changed []preparedBatchUpdate, replacements batchUniqueReplacementSet) error {
	var cursor [page.PageSize + 1]byte
	depSize := uint64(unsafe.Sizeof(txnhistory.Dependency{}))
	const maxInt = int(^uint(0) >> 1)

	for runtimeIdx, runtime := range runtimes {
		if !runtime.def.unique {
			continue
		}

		// Pre-count and validate every encoded unique key before any COW
		// admission or allocation so invalid keys fail cleanly without mutating
		// transaction leases or dependencies.
		var (
			depCount   int
			arenaBytes uint64
		)
		for _, item := range changed {
			if !preparedBatchUpdateIndexChanged(item, runtimeIdx) {
				continue
			}
			for _, encoded := range item.newState.valuesAt(runtimeIdx) {
				if len(encoded) > 65535 {
					return errors.New("collections: index key too large")
				}
				if depCount == maxInt {
					return memtable.ErrCOWCapacity
				}
				depCount++
				entryBytes := uint64(len(encoded)) + uint64(uniquePrefixEndLen(encoded))
				if entryBytes > ^uint64(0)-arenaBytes {
					return memtable.ErrCOWCapacity
				}
				arenaBytes += entryBytes
			}
		}
		if depCount == 0 {
			continue
		}

		// Batch-admit dependency slice growth and the single packed prefix/end
		// arena in one COW lease Resize per unique index.
		if depCount > maxInt-len(t.dependencies) {
			return memtable.ErrCOWCapacity
		}
		needCap := len(t.dependencies) + depCount
		var depBacking uint64
		if needCap > cap(t.dependencies) {
			if uint64(needCap) > ^uint64(0)/depSize {
				return memtable.ErrCOWCapacity
			}
			depBacking = memtable.COWAllocationCharge(uint64(needCap) * depSize)
		}
		if arenaBytes > uint64(maxInt) {
			return memtable.ErrCOWCapacity
		}
		arenaCharge := memtable.COWAllocationCharge(arenaBytes)
		if arenaCharge > ^uint64(0)-depBacking || depBacking+arenaCharge > ^uint64(0)-t.charge {
			return memtable.ErrCOWCapacity
		}
		totalCharge := depBacking + arenaCharge
		if totalCharge > 0 {
			if err := t.lease.Resize(t.charge + totalCharge); err != nil {
				return err
			}
			t.charge += totalCharge
		}
		if needCap > cap(t.dependencies) {
			next := make([]txnhistory.Dependency, len(t.dependencies), needCap)
			copy(next, t.dependencies)
			t.dependencies = next
		}
		arena := make([]byte, 0, arenaBytes)

		domain, hasDomain := g.probe.collection.domains.Get("index/" + runtime.def.name)
		ns := g.namespace()
		ns.Domain = nativeJSONSecondaryDomainNumber(g.probe.meta, runtimeIdx)

		var (
			read        nativeDomainRead
			canSkipSeek = true
		)
		if hasDomain {
			var err error
			read, err = newNativeDomainRead(domain, t.core.Snapshot())
			if err != nil {
				return err
			}
			canSkipSeek = domain.baseRoot == 0 && domain.captured == nil && domain.pending == nil
		}

		var scanErr error
	itemLoop:
		for _, item := range changed {
			if !preparedBatchUpdateIndexChanged(item, runtimeIdx) {
				continue
			}
			for _, encoded := range item.newState.valuesAt(runtimeIdx) {
				pStart := len(arena)
				arena = append(arena, encoded...)
				prefix := arena[pStart:len(arena):len(arena)]

				var end []byte
				if endLen := uniquePrefixEndLen(encoded); endLen > 0 {
					eStart := len(arena)
					arena = append(arena, prefix[:endLen]...)
					arena[len(arena)-1]++
					end = arena[eStart:len(arena):len(arena)]
				}

				t.dependencies = append(t.dependencies, txnhistory.Dependency{
					Namespace: ns,
					Kind:      txnhistory.RangeEffect,
					Key:       prefix,
					End:       end,
				})
				if canSkipSeek {
					continue
				}
				start := prefix
				for {
					entry, found, err := nativeJSONSeekLive(&read, &g.probe, start, end, cursor[:])
					if err != nil {
						scanErr = err
						break itemLoop
					}
					if !found {
						break
					}
					owner, err := indexKeyDocumentID(runtime.def.valueType, entry.Key)
					if err != nil {
						scanErr = err
						break itemLoop
					}
					if batchUpdateUniqueOwnerConflicts(runtime.def.name, encoded, owner, item.documentID, replacements) {
						scanErr = fmt.Errorf("%w %q", ErrUniqueIndexConflict, runtime.def.name)
						break itemLoop
					}
					if len(entry.Key) >= len(cursor) {
						scanErr = memtable.ErrCOWCapacity
						break itemLoop
					}
					n := copy(cursor[:], entry.Key)
					cursor[n] = 0
					start = cursor[:n+1]
				}
			}
		}
		read = nativeDomainRead{}
		if scanErr != nil {
			return scanErr
		}
	}
	return nil
}

// Evaluate the predicate and stage deletion under one original conditional
// transaction. Its read dependency prevents a concurrent replacement from being
// deleted after the predicate accepted an older value.
func (c *Collection) nativeDeleteDocumentIf(id []byte, predicate func([]byte) (bool, error)) (bool, error) {
	var lastErr error
	for attempt := 0; attempt < maxCollectionMutationRetries; attempt++ {
		deleted, err := c.nativeDeleteDocumentIfOnce(id, predicate)
		if !nativeSingleMutationRetryable(err) {
			return deleted, err
		}
		lastErr = err
		waitBeforeCollectionMutationRetry(attempt)
	}
	return false, collectionMutationRetryExhausted(lastErr)
}

func nativeSingleMutationRetryable(err error) bool {
	return !backenddb.CommitPublicationAccepted(err) && !errors.Is(err, ErrCommitAmbiguous) && errors.Is(err, backenddb.ErrConcurrentModification)
}

func (c *Collection) nativeDeleteDocumentIfOnce(id []byte, predicate func([]byte) (bool, error)) (deleted bool, resultErr error) {
	if c.manager.isClosing() {
		return false, backenddb.ErrClosed
	}
	if len(id) == 0 {
		return false, errors.New("collections: document id cannot be empty")
	}
	unlockVector, _, err := c.prepareNativeProducerMutation()
	if err != nil {
		return false, err
	}
	defer unlockVector()
	tx, err := c.nativeJSON.beginPreparedPooled(c.name)
	if err != nil {
		return false, err
	}
	defer func() { resultErr = errors.Join(resultErr, tx.releasePooled()) }()
	var priorDoc []byte
	if predicate != nil {
		current, err := tx.Get(id)
		if errors.Is(err, tree.ErrKeyNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		accepted, err := predicate(current)
		if err != nil || !accepted {
			return false, err
		}
		if c.RLSEnabled() && c.manager.changeStreamEnabled() {
			priorDoc = bytes.Clone(current)
		}
	} else if c.RLSEnabled() && c.manager.changeStreamEnabled() {
		if current, getErr := tx.Get(id); getErr == nil {
			priorDoc = bytes.Clone(current)
		}
	}
	count, err := tx.DeleteBatch([][]byte{id})
	if err != nil || count == 0 {
		return false, err
	}
	csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
	defer c.manager.exitChangeStreamCommit(csExclusive)
	err = tx.Commit()
	if (err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)) && csCaptured {
		c.manager.emitChangeEventWithPrior(ChangeOpDelete, c.name, id, priorDoc, nil, c.currentDocumentFormat())
	}
	if err != nil {
		return false, err
	}

	return true, nil
}

const nativeUpdateCommitCoalescerMaxBatch = 64

var errNativeCoalescedPreconditionChanged = errors.New("collections: native update precondition changed")

type nativeUpdateCommitItem struct {
	col         *Collection
	id          []byte
	expectedOld []byte
	stagedNew   []byte
	changeOp    ChangeOperationType
	replaceDoc  []byte
	incarnation uint64
	matched     bool
	modified    bool
	needRetry   bool
	err         error
	done        chan struct{}
}

var nativeUpdateCommitItemPool = sync.Pool{
	New: func() any {
		return &nativeUpdateCommitItem{
			done: make(chan struct{}, 1),
		}
	},
}

func (c *Collection) nativeUpdateDocument(id []byte, update func([]byte) ([]byte, bool, error), changeOp ChangeOperationType, replaceDoc []byte) (bool, bool, error) {
	if c == nil || c.nativeJSON == nil || c.nativeJSON.db == nil || durabilitycut.Enabled() || c.nativeJSON.db.NativeCommandWALGroupCommitActive() {
		return c.nativeUpdateDocumentSingle(id, update, changeOp, replaceDoc)
	}
	coord := collectionSchemaCoordinatorForDBCollection(c.nativeJSON.db, c.name)
	if coord == nil || coord.hasNativeVectorIndexes.Load() {
		return c.nativeUpdateDocumentSingle(id, update, changeOp, replaceDoc)
	}
	var lastErr error
	for attempt := 0; attempt < maxCollectionMutationRetries; attempt++ {
		if c.manager.isClosing() {
			return false, false, backenddb.ErrClosed
		}
		unlockVector, _, err := c.prepareNativeProducerMutation()
		if err != nil {
			if nativeSingleMutationRetryable(err) {
				lastErr = err
				waitBeforeCollectionMutationRetry(attempt)
				continue
			}
			return false, false, err
		}
		tx, err := c.nativeJSON.beginPreparedPooled(c.name)
		if err != nil {
			unlockVector()
			if nativeSingleMutationRetryable(err) {
				lastErr = err
				waitBeforeCollectionMutationRetry(attempt)
				continue
			}
			return false, false, err
		}
		results, err := tx.UpdateBatch([]UpdateBatchItem{{DocumentID: id, Update: update}})
		if err != nil {
			err = errors.Join(err, tx.releasePooled())
			unlockVector()
			if nativeSingleMutationRetryable(err) {
				lastErr = err
				waitBeforeCollectionMutationRetry(attempt)
				continue
			}
			var itemErr *UpdateBatchItemError
			if errors.As(err, &itemErr) && itemErr.Index == 0 {
				err = itemErr.Err
			}
			return false, false, err
		}
		if len(results) != 1 {
			closeErr := tx.releasePooled()
			unlockVector()
			return false, false, errors.Join(fmt.Errorf("collections: update result count %d for single update", len(results)), closeErr)
		}
		if !results[0].Matched || !results[0].Modified || len(tx.members) == 0 {
			closeErr := tx.releasePooled()
			unlockVector()
			if closeErr != nil {
				return false, false, closeErr
			}
			return results[0].Matched, results[0].Modified, nil
		}

		// User callback has finished concurrently on the caller's own goroutine
		// while holding producer admission and cohort membership. Coalesce only
		// the commit phase across concurrent callers without replaying callbacks
		// unless a same-key precondition changed.
		g := tx.binding(c.name)
		canCoalesce := g != nil &&
			g.typed == nil &&
			len(g.probe.meta.VectorIndexes) == 0 &&
			normalizedDocumentFormat(g.probe.meta.Options.DocumentFormat) != DocumentFormatTemplateV1 &&
			len(g.templateRecords) == 0 &&
			len(g.templateLearned) == 0 &&
			len(g.rows.rows) == 1 &&
			bytes.Equal(g.rows.rows[0].id, id)
		if !canCoalesce {
			commitErr := func() error {
				csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
				defer c.manager.exitChangeStreamCommit(csExclusive)
				var csPriorDoc, csFullDoc []byte
				if csCaptured {
					priorDoc, updatedDoc := g.changeStreamUpdateDocs(id)
					csFullDoc = replaceDoc
					if len(csFullDoc) == 0 {
						csFullDoc = bytes.Clone(updatedDoc)
					}
					if changeOp == ChangeOpUpdate {
						csPriorDoc = bytes.Clone(priorDoc)
					}
				}
				err := tx.commitNativePlanWithJournal(false, nil, false, nil, nil, nil, nil, nil)
				if (err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)) && csCaptured {
					c.manager.emitChangeEventWithPrior(changeOp, c.name, id, csPriorDoc, csFullDoc, c.currentDocumentFormat())
				}
				return err
			}()
			commitErr = errors.Join(commitErr, tx.releasePooled())
			unlockVector()
			if nativeSingleMutationRetryable(commitErr) {
				lastErr = commitErr
				waitBeforeCollectionMutationRetry(attempt)
				continue
			}
			if commitErr != nil {
				return false, false, commitErr
			}
			return true, true, nil
		}

		coord.nativeUpdateCommitMu.Lock()
		if !coord.nativeUpdateCommitActive {
			coord.nativeUpdateCommitActive = true
			coord.nativeUpdateCommitMu.Unlock()
			commitErr := func() error {
				csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
				defer c.manager.exitChangeStreamCommit(csExclusive)
				var csPriorDoc, csFullDoc []byte
				if csCaptured {
					priorDoc, updatedDoc := g.changeStreamUpdateDocs(id)
					csFullDoc = replaceDoc
					if len(csFullDoc) == 0 {
						csFullDoc = bytes.Clone(updatedDoc)
					}
					if changeOp == ChangeOpUpdate {
						csPriorDoc = bytes.Clone(priorDoc)
					}
				}
				err := tx.commitNativePlanWithJournal(false, nil, false, nil, nil, nil, nil, nil)
				if (err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)) && csCaptured {
					c.manager.emitChangeEventWithPrior(changeOp, c.name, id, csPriorDoc, csFullDoc, c.currentDocumentFormat())
				}
				return err
			}()
			commitErr = errors.Join(commitErr, tx.releasePooled())
			// Drain queued follower commits while still holding unlockVector so
			// coalesced commits never re-acquire vectorDDLMutationMu.RLock behind
			// a waiting DDL writer.
			coord.drainNativeUpdateCommitPending()
			unlockVector()
			if nativeSingleMutationRetryable(commitErr) {
				lastErr = commitErr
				waitBeforeCollectionMutationRetry(attempt)
				continue
			}
			if commitErr != nil {
				return false, false, commitErr
			}
			return true, true, nil
		}

		row := &g.rows.rows[0]
		item := nativeUpdateCommitItemPool.Get().(*nativeUpdateCommitItem)
		item.col = c
		item.id = id
		item.expectedOld = append(item.expectedOld[:0], row.opening...)
		item.stagedNew = append(item.stagedNew[:0], row.current...)
		item.changeOp = changeOp
		item.replaceDoc = replaceDoc
		item.incarnation = g.incarnation
		item.matched = false
		item.modified = false
		item.needRetry = false
		item.err = nil
		coord.nativeUpdateCommitPending = append(coord.nativeUpdateCommitPending, item)
		coord.nativeUpdateCommitMu.Unlock()

		// Release this caller's COW transaction/snapshot budget before waiting
		// for the leader to commit the coalesced batch.
		closeErr := tx.releasePooled()
		<-item.done
		unlockVector()

		matched, modified, needRetry, commitErr := item.matched, item.modified, item.needRetry, item.err
		item.col = nil
		item.id = nil
		item.changeOp = ""
		item.replaceDoc = nil
		item.err = nil
		if cap(item.expectedOld) > 64<<10 {
			item.expectedOld = nil
		}
		if cap(item.stagedNew) > 64<<10 {
			item.stagedNew = nil
		}
		nativeUpdateCommitItemPool.Put(item)

		if closeErr != nil {
			return false, false, errors.Join(commitErr, closeErr)
		}
		if needRetry {
			lastErr = commitErr
			waitBeforeCollectionMutationRetry(attempt)
			continue
		}
		if commitErr != nil {
			return false, false, commitErr
		}
		return matched, modified, nil
	}
	return false, false, collectionMutationRetryExhausted(lastErr)
}

func (coord *collectionSchemaCoordinator) drainNativeUpdateCommitPending() {
	var batchBuf [nativeUpdateCommitCoalescerMaxBatch]*nativeUpdateCommitItem
	var itemsBuf [nativeUpdateCommitCoalescerMaxBatch]UpdateBatchItem
	for {
		coord.nativeUpdateCommitMu.Lock()
		if len(coord.nativeUpdateCommitPending) == 0 {
			coord.nativeUpdateCommitActive = false
			coord.nativeUpdateCommitMu.Unlock()
			return
		}
		firstCol := coord.nativeUpdateCommitPending[0].col
		n := 0
		keep := 0
		pending := coord.nativeUpdateCommitPending
		for _, item := range pending {
			canBatch := n < nativeUpdateCommitCoalescerMaxBatch && item.col == firstCol
			if canBatch && n > 0 {
				for j := 0; j < n; j++ {
					if bytes.Equal(batchBuf[j].id, item.id) {
						canBatch = false
						break
					}
				}
			}
			if canBatch {
				batchBuf[n] = item
				n++
			} else {
				pending[keep] = item
				keep++
			}
		}
		clear(pending[keep:])
		coord.nativeUpdateCommitPending = pending[:keep]
		coord.nativeUpdateCommitMu.Unlock()

		batch := batchBuf[:n]
		if firstCol.manager.isClosing() {
			for _, it := range batch {
				it.err = backenddb.ErrClosed
				it.done <- struct{}{}
			}
			clear(batch)
			continue
		}
		btx, err := firstCol.nativeJSON.beginPreparedPooled(firstCol.name)
		if err != nil {
			retryable := nativeSingleMutationRetryable(err)
			for _, it := range batch {
				it.err = err
				it.needRetry = retryable
				it.done <- struct{}{}
			}
			clear(batch)
			continue
		}
		bg := btx.binding(firstCol.name)
		updateItems := itemsBuf[:n]
		for i, it := range batch {
			it := it
			incarnationMatch := bg != nil && bg.incarnation == it.incarnation
			updateItems[i] = UpdateBatchItem{
				DocumentID: it.id,
				Update: func(current []byte) ([]byte, bool, error) {
					if !incarnationMatch || !bytes.Equal(current, it.expectedOld) {
						return nil, false, errNativeCoalescedPreconditionChanged
					}
					return it.stagedNew, true, nil
				},
			}
		}
		mode := updateBatchModeNoSecondaryUniqueIndexChanges
		if n == 1 {
			mode = updateBatchModeAny
		}
		results, batched, err := firstCol.finishPreparedNativeUpdateBatchWithJournalDstChangeStream(btx, updateItems, mode, nil, nil, nil, nil, "", nil, batch)
		if err == nil && batched && len(results) == n {
			for i, it := range batch {
				it.matched = results[i].Matched
				it.modified = results[i].Modified
				it.done <- struct{}{}
			}
		} else if errors.Is(err, ErrCommitAmbiguous) {
			for _, it := range batch {
				it.err = err
				it.done <- struct{}{}
			}
		} else if n == 1 {
			it := batch[0]
			if errors.Is(err, errNativeCoalescedPreconditionChanged) || nativeSingleMutationRetryable(err) {
				it.err = err
				it.needRetry = true
			} else {
				var itemErr *UpdateBatchItemError
				if errors.As(err, &itemErr) && itemErr.Index == 0 {
					err = itemErr.Err
				}
				it.err = err
			}
			it.done <- struct{}{}
		} else {
			// Batch failed atomically; isolate per item without replaying
			// callbacks unless a specific item's precondition changed.
			for _, it := range batch {
				it := it
				if it.col.manager.isClosing() {
					it.err = backenddb.ErrClosed
					it.done <- struct{}{}
					continue
				}
				itx, ierr := it.col.nativeJSON.beginPreparedPooled(it.col.name)
				if ierr != nil {
					it.err = ierr
					it.needRetry = nativeSingleMutationRetryable(ierr)
					it.done <- struct{}{}
					continue
				}
				ig := itx.binding(it.col.name)
				incarnationMatch := ig != nil && ig.incarnation == it.incarnation
				singleItem := [...]UpdateBatchItem{{
					DocumentID: it.id,
					Update: func(current []byte) ([]byte, bool, error) {
						if !incarnationMatch || !bytes.Equal(current, it.expectedOld) {
							return nil, false, errNativeCoalescedPreconditionChanged
						}
						return it.stagedNew, true, nil
					},
				}}
				ires, _, ierr := it.col.finishPreparedNativeUpdateBatchWithJournalDstChangeStream(itx, singleItem[:], updateBatchModeAny, nil, nil, nil, nil, it.changeOp, it.replaceDoc, nil)
				if ierr == nil && len(ires) == 1 {
					it.matched = ires[0].Matched
					it.modified = ires[0].Modified
				} else if errors.Is(ierr, errNativeCoalescedPreconditionChanged) || nativeSingleMutationRetryable(ierr) {
					it.err = ierr
					it.needRetry = true
				} else {
					var itemErr *UpdateBatchItemError
					if errors.As(ierr, &itemErr) && itemErr.Index == 0 {
						ierr = itemErr.Err
					}
					it.err = ierr
				}
				it.done <- struct{}{}
			}
		}
		clear(updateItems)
		clear(batch)
	}
}

type nativeSingleRetryStripe struct {
	mu      sync.Mutex
	waiters atomic.Int32
}

func nativeRetryKeyStripe(id []byte) uint32 {
	var h uint32 = 2166136261
	for _, b := range id {
		h ^= uint32(b)
		h *= 16777619
	}
	return h & 63
}

func (c *Collection) nativeUpdateDocumentSingle(id []byte, update func([]byte) ([]byte, bool, error), changeOp ChangeOperationType, replaceDoc []byte) (bool, bool, error) {
	var lastErr error
	retryGateThreshold := 2
	if changeOp == ChangeOpReplace && !c.RLSEnabled() {
		retryGateThreshold = 1
	}
	var retryStripe *nativeSingleRetryStripe
	if c != nil && c.nativeJSON != nil && c.nativeJSON.db != nil {
		if coord := collectionSchemaCoordinatorForDBCollection(c.nativeJSON.db, c.name); coord != nil {
			retryStripe = &coord.nativeSingleRetryKeyMu[nativeRetryKeyStripe(id)]
		}
	}
	for attempt := 0; attempt < maxCollectionMutationRetries; attempt++ {
		var (
			results []UpdateBatchResult
			err     error
			closed  bool
		)
		func() {
			if retryStripe != nil && !durabilitycut.Enabled() {
				retrying := attempt >= retryGateThreshold
				if retrying {
					retryStripe.waiters.Add(1)
					defer retryStripe.waiters.Add(-1)
				}
				if retrying || retryStripe.waiters.Load() > 0 {
					retryStripe.mu.Lock()
					defer retryStripe.mu.Unlock()
					// Wait for any in-flight change-stream durable commit to
					// publish its new cut before capturing a fresh snapshot so
					// retrying hot-key writers don't spin against an active fsync.
					if c.manager != nil && c.manager.changeStreamEnabled() {
						if commitMu := c.manager.changeStreamCommitLock(); commitMu != nil {
							commitMu.Lock()
							commitMu.Unlock()
						}
					}
				}
			}
			items := [...]UpdateBatchItem{{DocumentID: id, Update: update}}
			if changeOp == ChangeOpReplace {
				if c.manager.isClosing() {
					closed = true
					return
				}
				lockVector, _, lockErr := c.prepareNativeProducerMutationLock()
				if lockErr != nil {
					err = lockErr
				} else {
					tx, txErr := c.nativeJSON.beginPreparedPooled(c.name)
					if txErr != nil {
						lockVector.unlock()
						err = txErr
					} else {
						results, _, err = c.finishPreparedNativeUpdateBatchWithJournalDstChangeStream(tx, items[:], updateBatchModeAny, nil, nil, nil, nil, changeOp, replaceDoc, nil)
						lockVector.unlock()
					}
				}
			} else {
				results, err = c.nativeUpdateBatch(items[:])
			}
		}()
		if closed {
			return false, false, backenddb.ErrClosed
		}
		if nativeSingleMutationRetryable(err) {
			lastErr = err
			waitBeforeCollectionMutationRetry(attempt)
			continue
		}
		if err != nil {
			var item *UpdateBatchItemError
			if errors.As(err, &item) && item.Index == 0 {
				err = item.Err
			}
			return false, false, err
		}
		if len(results) != 1 {
			return false, false, fmt.Errorf("collections: update result count %d for single update", len(results))
		}
		return results[0].Matched, results[0].Modified, nil
	}
	return false, false, collectionMutationRetryExhausted(lastErr)
}
