package collections

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/tree"
)

// sourcePublicationHooks are package-test observation/fault points. Every hook
// except afterPublish runs before the durable publication boundary.
type sourcePublicationHooks struct {
	afterDeletePlan func() error
	afterInsertPlan func() error
	afterParentPlan func() error
	beforePublish   func() error
	afterPublish    func() error
}

type sourceReplacementPlan struct {
	sourceImportV2       *sourceImportPublicationV2
	meta                 CollectionMeta
	catalog              *collectionCatalog
	snap                 *backenddb.Snapshot
	baseUserRoot         uint64
	baseSystemRoot       uint64
	baseCommitSeq        uint64
	rootNames            []string
	baseRootIDs          map[string]uint64
	policies             []backenddb.OrderedRootStoragePolicy
	deltaTables          []memtable.Table
	deleteCount          int
	unchangedCount       int
	unchanged            []bool
	oldTextDocuments     map[string][]byte
	deleteColumnDocs     []columnWriteDocument
	insertColumnDocs     []columnWriteDocument
	commandWAL           *backenddb.CommandWALIntent
	skipChangeStreamEmit bool
}

type sourceReplacementDeletePlanner func(*backenddb.Snapshot, *collectionCatalog) ([][]byte, error)

func (plan *sourceReplacementPlan) close() {
	if plan == nil {
		return
	}
	if plan.snap != nil {
		_ = plan.snap.Close()
		plan.snap = nil
	}
	resetCollectionTables(plan.deltaTables)
	plan.deltaTables = nil
}

// replaceChunkSourceDocuments publishes one source's old parent/children
// removal and complete replacement as one dependency-closed collection root
// group. Insert state wins for deterministic child IDs present in both sets.

func (c *Collection) replaceChunkSourceDocuments(parentID []byte, insertIDs, insertDocs [][]byte, hooks *sourcePublicationHooks) (int, error) {
	return c.replaceSourceDocumentsAtomic(parentID, nil, insertIDs, insertDocs, nil, hooks)
}

func (c *Collection) replaceSourceDocumentsWithCommandWALIntent(deleteIDs, insertIDs, insertDocs [][]byte, replay *backenddb.CommandWALIntent, hooks *sourcePublicationHooks) (int, error) {
	return c.replaceSourceDocumentsAtomic(nil, deleteIDs, insertIDs, insertDocs, replay, hooks)
}

func (c *Collection) replaceSourceDocumentsAtomic(parentID []byte, deleteIDs, insertIDs, insertDocs [][]byte, replay *backenddb.CommandWALIntent, hooks *sourcePublicationHooks) (int, error) {
	if c == nil {
		return 0, errCollectionNil
	}
	if c.db == nil {
		return 0, errCollectionDBNil
	}
	if len(insertIDs) != len(insertDocs) {
		return 0, fmt.Errorf("collections: source replacement ids=%d documents=%d", len(insertIDs), len(insertDocs))
	}
	if err := c.ensureWriteDomainOpen(); err != nil {
		return 0, err
	}
	unlockSchema := c.lockCollectionSchemaRead()
	defer unlockSchema()
	admissionState := c.lockCollectionCommandWALAdmission()
	admission := &admissionState
	defer admission.unlock()
	return c.replaceSourceDocumentsAtomicSchemaLocked(parentID, deleteIDs, insertIDs, insertDocs, replay, hooks, nil, admission)
}

func (c *Collection) replaceSourceDocumentsAtomicSchemaLocked(parentID []byte, deleteIDs, insertIDs, insertDocs [][]byte, replay *backenddb.CommandWALIntent, hooks *sourcePublicationHooks, projection *trustedFloat32Projection, admissions ...*collectionCommandWALAdmission) (int, error) {
	return c.replaceSourceDocumentsAtomicModeSchemaLocked(parentID, deleteIDs, insertIDs, insertDocs, replay, hooks, projection, false, nil, admissions...)
}

func (c *Collection) replaceSourceDocumentsAtomicModeSchemaLocked(parentID []byte, deleteIDs, insertIDs, insertDocs [][]byte, replay *backenddb.CommandWALIntent, hooks *sourcePublicationHooks, projection *trustedFloat32Projection, upsert bool, insertStats *CollectionInsertStats, admissions ...*collectionCommandWALAdmission) (int, error) {
	admission := collectionCommandWALAdmissionArgument(admissions)
	if admission == nil {
		admissionState := c.lockCollectionCommandWALAdmission()
		admission = &admissionState
		defer admission.unlock()
	}
	unlockMutation := c.lockMutation()
	mutationLocked := true
	defer func() {
		if mutationLocked {
			unlockMutation.Unlock()
		}
	}()
	previousAdmissionMutation, previousAdmissionHeld := admission.bindMutation(&unlockMutation, &mutationLocked)
	defer admission.restoreMutation(previousAdmissionMutation, previousAdmissionHeld)
	if err := c.flushBufferedWritesWithVectorAdmissionLocked(); err != nil {
		return 0, err
	}
	replacedChildren := -1
	if len(parentID) != 0 {
		oldChildren, _, err := c.chunkChildrenUnlocked(parentID)
		if err != nil {
			return 0, err
		}
		replacedChildren = len(oldChildren)
		deleteIDs = make([][]byte, 0, len(oldChildren)+1)
		deleteIDs = append(deleteIDs, oldChildren...)
		deleteIDs = append(deleteIDs, bytes.Clone(parentID))
	}

	var lastErr error
	for attempt := 0; attempt < maxCollectionMutationRetries; attempt++ {
		var planStarted time.Time
		if insertStats != nil {
			planStarted = time.Now()
		}
		plan, err := c.buildSourceReplacementPlan(deleteIDs, insertIDs, insertDocs, nil, replay, hooks, projection, upsert)
		if insertStats != nil {
			insertStats.SourceReplacementPlan += time.Since(planStarted)
		}
		if err != nil {
			if (replay == nil || replay.AssignedLSN() == 0) && isRetriableCollectionMutationError(err) {
				lastErr = err
				waitBeforeCollectionMutationRetry(attempt)
				continue
			}
			return 0, err
		}
		deleted := plan.deleteCount + plan.unchangedCount
		if upsert && plan.unchangedCount == len(insertIDs) {
			plan.close()
			return deleted, nil
		}
		var publishStarted time.Time
		if insertStats != nil {
			publishStarted = time.Now()
		}
		publishErr := c.publishSourceReplacementPlan(plan, hooks, insertStats, admission)
		if insertStats != nil {
			insertStats.Publish += time.Since(publishStarted)
		}
		assigned := plan.commandWAL != nil && plan.commandWAL.AssignedLSN() != 0
		plan.close()
		if !assigned && isRetriableCollectionMutationError(publishErr) {
			lastErr = publishErr
			waitBeforeCollectionMutationRetry(attempt)
			continue
		}
		published := publishErr == nil || backenddb.CommitPublicationAccepted(publishErr) || errors.Is(publishErr, ErrCommitAmbiguous)
		if !published {
			return 0, publishErr
		}
		reconcileIDs := make([][]byte, 0, len(deleteIDs)+len(insertIDs))
		seen := make(map[string]struct{}, len(deleteIDs)+len(insertIDs))
		for _, ids := range [][][]byte{deleteIDs, insertIDs} {
			for _, id := range ids {
				if _, ok := seen[string(id)]; ok {
					continue
				}
				seen[string(id)] = struct{}{}
				reconcileIDs = append(reconcileIDs, id)
			}
		}
		if c.typedGraphServingPolicy() == nil {
			c.invalidateOnlineVectorStates()
		}
		var notifyErr error
		if _, replaying := replay.ReplayAssignedLSN(); replaying {
			// Replay folded an already-restored partition-live carrier into the
			// accepted document root group. Never route replay back through the
			// ordinary load/build path or apply the same carrier mutation twice.
			notifyErr = c.reconcileVectorPartitionLiveReplay(reconcileIDs)
		} else {
			notifyErr = c.reconcileVectorIndexes(reconcileIDs)
		}
		if notifyErr != nil {
			c.invalidateRegisteredVectorIndexDocumentCoverage()
			notifyErr = commitAmbiguousError("atomic source replacement vector maintenance", notifyErr)
		}
		if publishErr != nil || notifyErr != nil {
			return deleted, errors.Join(publishErr, notifyErr)
		}
		if replacedChildren >= 0 {
			return replacedChildren, nil
		}
		return deleted, nil
	}
	return 0, collectionMutationRetryExhausted(lastErr)
}

func (c *Collection) buildSourceReplacementPlan(deleteIDs, insertIDs, insertDocs [][]byte, deletePlanner sourceReplacementDeletePlanner, replay *backenddb.CommandWALIntent, hooks *sourcePublicationHooks, projection *trustedFloat32Projection, upsert bool) (*sourceReplacementPlan, error) {
	return c.buildSourceReplacementPlanWithSourceImportV2(deleteIDs, insertIDs, insertDocs, deletePlanner, replay, hooks, projection, upsert, false)
}

func (c *Collection) buildSourceReplacementPlanWithSourceImportV2(deleteIDs, insertIDs, insertDocs [][]byte, deletePlanner sourceReplacementDeletePlanner, replay *backenddb.CommandWALIntent, hooks *sourcePublicationHooks, projection *trustedFloat32Projection, upsert, sourceImport bool) (*sourceReplacementPlan, error) {
	if sourceImport && (upsert || len(deleteIDs) != 0 || deletePlanner != nil) {
		return nil, errors.New("collections: source import cannot delete or replace rows")
	}

	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, backenddb.ErrClosed
	}
	plan := &sourceReplacementPlan{snap: snap, skipChangeStreamEmit: replay != nil}
	fail := func(err error) (*sourceReplacementPlan, error) {
		plan.close()
		return nil, err
	}
	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return fail(err)
	}
	if catalog == nil {
		return fail(errCollectionNotFound)
	}
	if err := rejectCatalogRootOverlaysForWrite(catalog); err != nil {
		return fail(err)
	}
	meta := catalog.meta
	c.setMeta(meta)
	plannerOptions, err := collectionPlannerOptionsForDB(c.db, meta)
	if err != nil {
		return fail(err)
	}
	plannerOptions = collectionOptionsWithTemplateV1Resolver(plannerOptions, snap, catalog)
	if projection != nil {
		if err := validateTypedProjectionMeta(meta, projection); err != nil {
			return fail(err)
		}
		plannerOptions.typedProjection = projection
	}
	if !sourceImport {
		if err := requireColumnStoreWriteOperationSupported(meta, ColumnPublishOperationDelete); err != nil {
			return fail(err)
		}
	}
	if err := requireColumnStoreWriteOperationSupportedWithSourceImportV2(meta, ColumnPublishOperationInsert, sourceImport); err != nil {
		return fail(err)
	}
	plan.meta = meta
	plan.catalog = catalog
	plan.baseUserRoot = snapshotUserRoot(snap)
	plan.baseSystemRoot = snapshotSystemRoot(snap)
	plan.baseCommitSeq = snapshotCommitSeq(snap)
	plan.baseRootIDs = make(map[string]uint64)

	if deletePlanner != nil {
		deleteIDs, err = deletePlanner(snap, catalog)
		if err != nil {
			return fail(err)
		}
	}

	var upsertDocuments [][]byte
	if upsert {
		upsertDocuments = insertDocs
	}
	if err := c.appendSourceDeleteDeltas(plan, deleteIDs, plannerOptions, upsertDocuments); err != nil {
		return fail(err)
	}
	if upsert && plan.unchangedCount == len(insertIDs) {
		return plan, nil
	}
	if plan.unchangedCount != 0 {
		changedIDs := make([][]byte, 0, len(insertIDs)-plan.unchangedCount)
		changedDocs := make([][]byte, 0, len(insertDocs)-plan.unchangedCount)
		for i, id := range insertIDs {
			if !plan.unchanged[i] {
				changedIDs = append(changedIDs, id)
				changedDocs = append(changedDocs, insertDocs[i])
			}
		}
		insertIDs, insertDocs = changedIDs, changedDocs
		deleteIDs = changedIDs
	}
	if hooks != nil && hooks.afterDeletePlan != nil {
		if err := hooks.afterDeletePlan(); err != nil {
			return fail(err)
		}
	}

	indexRuntimes, indexRuntimesErr := catalog.cachedIndexRuntimes()
	insertPlanner := insertBatchPlanner{
		collection:             meta.Name,
		primaryRoot:            catalog.primaryRootName,
		templateRoot:           catalog.templateRootName,
		indexStateRoot:         catalog.indexStateRootName,
		cachedIndexRuntimes:    indexRuntimes,
		cachedIndexRuntimesErr: indexRuntimesErr,
		options:                plannerOptions,
	}
	insertPlan, err := insertPlanner.planInsertBatch(insertIDs, insertDocs)
	if err != nil {
		return fail(err)
	}
	defer resetCollectionRunTables(insertPlan.runs)
	replacing := make(map[string]struct{}, len(deleteIDs))
	for _, id := range deleteIDs {
		replacing[string(id)] = struct{}{}
	}
	if err := insertPlan.checkPersistedConflictsReplacing(snap, catalog, replacing); err != nil {
		return fail(err)
	}
	if len(meta.TextIndexes) > 0 {
		if err := c.appendSourceTextDeltas(plan, insertIDs, insertDocs, plannerOptions); err != nil {
			return fail(err)
		}
	}
	if hooks != nil && hooks.afterInsertPlan != nil {
		if err := hooks.afterInsertPlan(); err != nil {
			return fail(err)
		}
	}
	if hooks != nil && hooks.afterParentPlan != nil {
		if err := hooks.afterParentPlan(); err != nil {
			return fail(err)
		}
	}
	for i := range insertPlan.runs {
		run := &insertPlan.runs[i]
		plan.rootNames = append(plan.rootNames, run.name)
		plan.baseRootIDs[run.name] = catalog.rootID(run.name)
		plan.policies = append(plan.policies, run.storagePolicy)
		plan.deltaTables = append(plan.deltaTables, run.table)
		run.table = nil
	}
	docs, err := collectionDocumentsFromBatchInput(insertIDs, insertDocs)
	if err != nil {
		return fail(err)
	}
	plan.insertColumnDocs = columnWriteDocumentsFromCommitLog(docs)
	if projection != nil {
		apply := applyTypedProjection
		if plan.unchangedCount != 0 {
			apply = applyTypedProjectionSubset
		}
		if err := apply(insertIDs, plan.insertColumnDocs, projection); err != nil {
			return fail(err)
		}
	}
	if replay != nil {
		plan.commandWAL = replay
	} else if c.commandWALActive(nil) {
		plan.commandWAL, err = c.newCollectionReplaceSourceCommandWALIntent(deleteIDs, docs, nil, projection)
		if err != nil {
			return fail(err)
		}
	}
	if err := c.requireColumnStoreCommandWAL(meta, plan.commandWAL); err != nil {
		return fail(err)
	}
	return plan, nil
}

func (c *Collection) appendSourceDeleteDeltas(plan *sourceReplacementPlan, documentIDs [][]byte, plannerOptions collectionOptions, upsertDocuments [][]byte) error {
	if plan == nil || plan.snap == nil || plan.catalog == nil || len(documentIDs) == 0 {
		return nil
	}
	primaryRootName := collectionPrimaryRootName(plan.meta.Name)
	primaryRoot := plan.catalog.rootID(primaryRootName)
	if primaryRoot == 0 {
		return nil
	}
	runtimes, err := plan.catalog.cachedIndexRuntimes()
	if err != nil {
		return err
	}
	type existingDelete struct {
		id           []byte
		state        documentIndexState
		document     []byte
		primaryValue []byte
	}
	existing := make([]existingDelete, 0, len(documentIDs))
	var typedOldView *CollectionReadView
	if upsertDocuments != nil {
		typedOldView = newCollectionReadViewAtSnapshot(c, plan.snap, plan.catalog, false, "")
		defer typedOldView.Close()
	}
	var primaryValues [][]byte
	var primaryFound []bool
	if typedOldView != nil && (len(runtimes) == 0 || columnStoreTypedScalarIndexesSupported(plan.meta)) {
		// Typed index state does not need the raw primary entry. Group these
		// reads by leaf, owning values in input order before planning deletions.
		primaryValues = make([][]byte, len(documentIDs))
		primaryFound = make([]bool, len(documentIDs))
		if err := collectionGetManyViewAtCatalogRoot(plan.snap, plan.catalog, primaryRootName, documentIDs, func(i int, _ []byte, value []byte, found bool) error {
			primaryFound[i] = found
			if found {
				primaryValues[i] = bytes.Clone(value)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	for documentIndex, documentID := range documentIDs {
		var entry node.LeafEntry
		if primaryFound != nil {
			if !primaryFound[documentIndex] {
				continue
			}
			entry.Value = primaryValues[documentIndex] // Already pointer-resolved.
		} else {
			entry, _, err = collectionGetEntryAtCatalogRoot(plan.snap, plan.catalog, primaryRootName, documentID)
			if errors.Is(err, tree.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if entry.Flags&node.FlagTombstone != 0 {
				continue
			}
		}
		item := existingDelete{id: documentID}
		if columnStoreRetainedPayloadUsesSemanticStreamV1(plan.meta.Options.ColumnStore) {
			primaryValue, ok, err := columnRetainedSemanticStreamV1PrimaryValueForReclaim(plan.snap, plan.catalog, primaryRootName, documentID, entry)
			if err != nil {
				return err
			}
			if ok {
				item.primaryValue = primaryValue
			}
		}
		if primaryFound != nil {
			item.document = entry.Value
		} else if len(plan.meta.TextIndexes) > 0 || typedOldView != nil {
			document, found, err := collectionGetAppendAtCatalogRoot(plan.snap, plan.catalog, primaryRootName, documentID, nil)
			if err != nil {
				return err
			}
			if found {
				item.document = document
			}
		}
		if typedOldView != nil && bytes.Equal(item.document, bytes.TrimSpace(upsertDocuments[documentIndex])) {
			equal, err := typedOldView.typedReplacementValuesEqual(documentID, plannerOptions.typedProjection.typedRows[string(documentID)])
			if err != nil {
				return err
			}
			if equal {
				if plan.unchanged == nil {
					plan.unchanged = make([]bool, len(documentIDs))
				}
				plan.unchanged[documentIndex] = true
				plan.unchangedCount++
				continue
			}
		}
		if len(runtimes) > 0 {
			item.state, err = loadDeleteIndexState(plan.snap, plan.catalog, documentID, entry.Value, runtimes, plannerOptions)
			if err != nil {
				return err
			}
		}
		existing = append(existing, item)
	}
	plan.deleteCount = len(existing)
	if len(existing) == 0 {
		return nil
	}
	deleteIDs := make([][]byte, len(existing))
	for i := range existing {
		deleteIDs[i] = existing[i].id
	}
	plan.deleteColumnDocs = columnWriteDocumentsFromIDs(deleteIDs)
	if len(plan.meta.TextIndexes) > 0 {
		plan.oldTextDocuments = make(map[string][]byte, len(existing))
		for _, item := range existing {
			plan.oldTextDocuments[string(item.id)] = item.document
		}
	}
	plan.rootNames = append(plan.rootNames, primaryRootName)
	plan.baseRootIDs[primaryRootName] = primaryRoot
	plan.policies = append(plan.policies, plannerOptions.dataStoragePolicy)
	plan.deltaTables = append(plan.deltaTables, buildDeleteRootDeltaTable(deleteIDs))

	if len(runtimes) > 0 {
		if persistIndexStateForOptions(plannerOptions) {
			stateRootName := collectionIndexStateRootName(plan.meta.Name)
			if stateRootID := plan.catalog.rootID(stateRootName); stateRootID != 0 {
				plan.rootNames = append(plan.rootNames, stateRootName)
				plan.baseRootIDs[stateRootName] = stateRootID
				plan.policies = append(plan.policies, plannerOptions.indexStateStoragePolicy)
				plan.deltaTables = append(plan.deltaTables, buildDeleteRootDeltaTable(deleteIDs))
			}
		}
		for _, runtime := range runtimes {
			rootName := collectionSecondaryRootName(plan.meta.Name, runtime.def.name)
			rootID := plan.catalog.rootID(rootName)
			if rootID == 0 {
				continue
			}
			var table memtable.Table
			for _, item := range existing {
				if len(item.state[runtime.def.name]) == 0 {
					continue
				}
				if table == nil {
					table = newCollectionRunTable(len(existing))
				}
				if err := deleteSecondaryEntriesForDocument(table, runtime, item.state, item.id); err != nil {
					resetCollectionRunTable(table)
					return err
				}
			}
			if table == nil {
				continue
			}
			table.Freeze()
			plan.rootNames = append(plan.rootNames, rootName)
			plan.baseRootIDs[rootName] = rootID
			plan.policies = append(plan.policies, runtime.def.storagePolicy)
			plan.deltaTables = append(plan.deltaTables, table)
		}
	}
	var semanticReclaimValues [][]byte
	for _, item := range existing {
		if len(item.primaryValue) != 0 {
			semanticReclaimValues = append(semanticReclaimValues, item.primaryValue)
		}
	}
	return appendColumnRetainedSemanticStreamV1ReclaimDeltas(c.db, plan.snap, plan.catalog, plan.meta, deleteIDs, semanticReclaimValues, nil, &plan.rootNames, plan.baseRootIDs, &plan.policies, &plan.deltaTables)
}

func (c *Collection) appendSourceTextDeltas(plan *sourceReplacementPlan, insertIDs, insertDocs [][]byte, plannerOptions collectionOptions) error {
	if plan == nil || len(plan.meta.TextIndexes) == 0 {
		return nil
	}
	mutations := make([]textDocumentMutation, 0, len(plan.oldTextDocuments)+len(insertIDs))
	for i, id := range insertIDs {
		mutation := textDocumentMutation{documentID: id, newDocument: insertDocs[i], setNew: true}
		if old, ok := plan.oldTextDocuments[string(id)]; ok {
			mutation.oldDocument = old
			mutation.deleteOld = true
			delete(plan.oldTextDocuments, string(id))
		}
		mutations = append(mutations, mutation)
	}
	for id, old := range plan.oldTextDocuments {
		mutations = append(mutations, textDocumentMutation{
			documentID: []byte(id), oldDocument: old, deleteOld: true,
		})
	}
	if len(mutations) == 0 {
		return nil
	}
	return appendTextIndexMutationDeltas(plan.snap, plan.catalog, plannerOptions, mutations, &plan.rootNames, plan.baseRootIDs, &plan.policies, &plan.deltaTables)
}

func (plan *insertBatchPlan) checkPersistedConflictsReplacing(snap *backenddb.Snapshot, catalog *collectionCatalog, replacing map[string]struct{}) error {
	if plan == nil || snap == nil || catalog == nil {
		return errors.New("collections: source replacement conflict check missing plan state")
	}
	if len(plan.primaryKeys) != len(plan.resultIDs) {
		return fmt.Errorf("collections: source replacement conflict check missing primary keys")
	}
	rootName := collectionPrimaryRootName(catalog.meta.Name)
	for _, key := range plan.primaryKeys {
		// Delete planning already checked each replacement ID on this snapshot.
		if _, ok := replacing[string(key)]; ok {
			continue
		}
		entry, _, err := collectionGetEntryAtCatalogRoot(snap, catalog, rootName, key)
		if errors.Is(err, tree.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if entry.Flags&node.FlagTombstone == 0 {
			return ErrDocumentExists
		}
	}
	uniqueNames := uniqueIndexNamesWithDataOrOverlays(catalog)
	runs, err := plan.uniqueProbeRunsForPersistedConflictIndexes(func(indexName string) bool {
		_, ok := uniqueNames[indexName]
		return ok
	})
	if err != nil {
		return err
	}
	for _, run := range runs {
		rootName := collectionSecondaryRootName(catalog.meta.Name, run.indexName)
		indexDef, ok := findIndex(catalog.meta.Indexes, run.indexName)
		if !ok {
			return fmt.Errorf("collections: source replacement missing unique index definition %q", run.indexName)
		}
		for _, prefix := range run.prefixes {
			it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, prefix, prefixEnd(prefix), false)
			if err != nil {
				return err
			}
			for it != nil && it.Valid() {
				key := it.UnsafeKey()
				if len(key) < len(prefix) {
					_ = it.Close()
					return errors.New("collections: malformed unique index entry during source replacement")
				}
				documentID := key[len(prefix):]
				if indexDef.ValueType == IndexValueBSONOrderedV2 {
					documentID, err = bsonIndexKeyDocumentIDV2(key)
					if err != nil {
						_ = it.Close()
						return err
					}
				}
				if _, ok := replacing[string(documentID)]; !ok {
					_ = it.Close()
					return fmt.Errorf("%w %q", ErrUniqueIndexConflict, run.indexName)
				}
				it.Next()
			}
			if it != nil {
				iterErr := it.Error()
				closeErr := it.Close()
				if iterErr != nil {
					return iterErr
				}
				if closeErr != nil {
					return closeErr
				}
			}
		}
	}
	return nil
}

func (c *Collection) publishSourceReplacementPlan(plan *sourceReplacementPlan, hooks *sourcePublicationHooks, insertStats *CollectionInsertStats, admissions ...*collectionCommandWALAdmission) error {
	if plan == nil {
		return errors.New("collections: missing source replacement plan")
	}
	rootNames, tables, policies, cleanupCoalesced, err := coalesceCollectionRootDeltaTables(plan.meta.Name, plan.rootNames, plan.deltaTables, plan.policies)
	if err != nil {
		return err
	}
	defer cleanupCoalesced()
	var immediateColumnInput columnWritePublishInput
	if columnStoreWriteEnabled(plan.meta) {
		operation := ColumnPublishOperationUpdate
		if len(plan.deleteColumnDocs) == 0 {
			operation = ColumnPublishOperationInsert
		}
		immediateColumnInput = columnWritePublishInput{
			meta: plan.meta, catalog: plan.catalog, baseCommitSeq: plan.baseCommitSeq, baseSystemRoot: plan.baseSystemRoot,
			rootNames: cloneColumnPublishRootNames(rootNames), baseRootIDs: cloneColumnPublishBaseRootIDs(plan.baseRootIDs),
			commandWALIntent: plan.commandWAL, rawPublishLocked: true, operation: operation, sourceImportV2: plan.sourceImportV2,
			documents: plan.insertColumnDocs, sourceDeleteDocuments: plan.deleteColumnDocs, rows: len(plan.insertColumnDocs), insertStats: insertStats,
		}
		var cleanup func()
		immediateColumnInput, cleanup, err = c.prepareImmediateTypedGraphEncoded(immediateColumnInput, tables)
		if err != nil {
			return err
		}
		defer cleanup()
	}
	tables, cleanupPointerized, err := pointerizeCollectionRootDeltaTables(c.db, plan.meta, rootNames, tables)
	if err != nil {
		return err
	}
	defer cleanupPointerized()
	ordered, cleanupDeltas, err := buildRootDeltaBatchPublishInputsFromTables(plan.meta.Name, rootNames, tables, plan.baseRootIDs, policies)
	if err != nil {
		return err
	}
	defer cleanupDeltas()
	if hooks != nil && hooks.beforePublish != nil {
		if err := hooks.beforePublish(); err != nil {
			return err
		}
	}
	preflight := func() error {
		return c.validateMutationRootDescriptors(plan.snap.Pager(), plan.baseUserRoot, plan.baseSystemRoot, plan.baseCommitSeq)
	}
	var newSystemRoot uint64
	var rootIDs []uint64
	var publishMeta = plan.meta
	var publishRootNames = rootNames
	publish := func() error {
		if columnStoreWriteEnabled(plan.meta) {
			newSystemRoot, rootIDs, publishMeta, publishRootNames, err = c.publishRootDeltaBatchGroupMaybeColumn(ordered, preflight, immediateColumnInput)
			return err
		}
		input := columnWritePublishInput{
			meta: plan.meta, baseCommitSeq: plan.baseCommitSeq, baseSystemRoot: plan.baseSystemRoot,
			rootNames: cloneColumnPublishRootNames(rootNames), baseRootIDs: cloneColumnPublishBaseRootIDs(plan.baseRootIDs),
			commandWALIntent: plan.commandWAL, rawPublishLocked: plan.commandWAL != nil, sourceImportV2: plan.sourceImportV2,
		}
		newSystemRoot, rootIDs, err = c.publishRootDeltaBatchGroupWithoutColumn(ordered, preflight, input)
		return err
	}
	coord := c.collectionSchemaCoordinator()
	if coord != nil {
		coord.liveDocCount.beginMutation()
	}
	var (
		nextCatalog   *collectionCatalog
		rootCountErr  error
		publishAccept bool
	)
	func() {
		var csCaptured bool
		if !plan.skipChangeStreamEmit {
			var csExclusive bool
			csCaptured, csExclusive = c.manager.enterChangeStreamCommit()
			defer c.manager.exitChangeStreamCommit(csExclusive)
		}
		if err = c.withCommandWALPublishCoordinatorAdmission(plan.commandWAL, collectionCommandWALAdmissionArgument(admissions), preflight, publish); err != nil {
			publishAccept = backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)
			if !plan.skipChangeStreamEmit && publishAccept && csCaptured {
				if csDrafts := c.buildSourceReplacementChangeEvents(plan, nil); len(csDrafts) > 0 {
					c.manager.emitChangeEvents(csDrafts)
				}
			}
			return
		}
		if len(rootIDs) != len(publishRootNames) {
			if !plan.skipChangeStreamEmit && csCaptured {
				if csDrafts := c.buildSourceReplacementChangeEvents(plan, nil); len(csDrafts) > 0 {
					c.manager.emitChangeEvents(csDrafts)
				}
			}
			rootCountErr = &CommitAmbiguousError{
				Operation: "atomic source replacement root publication",
				Err:       unexpectedOrderedRootCountError(plan.meta.Name, len(publishRootNames), len(rootIDs)),
			}
			return
		}
		nextCatalog = cloneCatalogWithRootUpdates(plan.catalog, publishMeta, publishRootNames, rootIDs)
		if !plan.skipChangeStreamEmit && csCaptured {
			if csDrafts := c.buildSourceReplacementChangeEvents(plan, nextCatalog); len(csDrafts) > 0 {
				c.manager.emitChangeEvents(csDrafts)
			}
		}
	}()
	if err != nil {
		if coord != nil {
			if publishAccept {
				coord.liveDocCount.endMutationInvalidate()
			} else {
				coord.liveDocCount.endMutationNoop()
			}
		}
		return err
	}
	if rootCountErr != nil {
		if coord != nil {
			coord.liveDocCount.endMutationInvalidate()
		}
		return rootCountErr
	}
	if coord != nil {
		coord.liveDocCount.endMutationInvalidate()
	}
	c.setMeta(publishMeta)
	c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
	c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
	c.clearWriteDomainPrimaryDocumentCache()
	if hooks != nil && hooks.afterPublish != nil {
		if err := hooks.afterPublish(); err != nil {
			return &CommitAmbiguousError{Operation: "atomic source replacement after publication", Err: err}
		}
	}
	return nil
}

func buildColumnSourceReplacementRowLocatorDeltaBatch(plan ColumnPublishPlan, deleted, inserted []columnWriteDocument, baseRoot uint64, policy backenddb.OrderedRootStoragePolicy) (backenddb.OrderedRootDeltaBatchPublishInput, func(), error) {
	table := newCollectionRunTable(len(deleted) + len(inserted))
	for _, document := range deleted {
		if len(document.ID) == 0 {
			resetCollectionRunTable(table)
			return backenddb.OrderedRootDeltaBatchPublishInput{}, func() {}, errors.New("collections: source replacement row locator delete missing document id")
		}
		table.DeleteSteal(bytes.Clone(document.ID))
	}
	for row, document := range inserted {
		if len(document.ID) == 0 {
			resetCollectionRunTable(table)
			return backenddb.OrderedRootDeltaBatchPublishInput{}, func() {}, errors.New("collections: source replacement row locator insert missing document id")
		}
		setCollectionRunValue(table, bytes.Clone(document.ID), encodeColumnPrimaryRowLocator(DocumentRowRef{
			Generation:        plan.UpdatedActiveManifest.Generation,
			PartID:            columnPhysicalRowAssetPartID + (1 << 32),
			RowIndex:          row,
			AppliedCommandLSN: plan.AppliedCommandLSN,
		}))
	}
	table.Freeze()
	it := table.NewIterator(nil, nil)
	delta, err := backenddb.OrderedRootDeltaBatchFromIterator(it)
	if err != nil {
		_ = it.Close()
		resetCollectionRunTable(table)
		return backenddb.OrderedRootDeltaBatchPublishInput{}, func() {}, err
	}
	cleanup := func() {
		_ = delta.Close()
		_ = it.Close()
		resetCollectionRunTable(table)
	}
	return backenddb.OrderedRootDeltaBatchPublishInput{BaseRoot: baseRoot, Delta: delta, StoragePolicy: policy}, cleanup, nil
}
