package collections

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"sync/atomic"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
)

var errIngestPrebuiltSchemaChanged = errors.New("collections: ingest prebuilt schema changed")

type ingestColumnPrebuildOptions struct {
	trustedValidJSON     bool
	allProjectedDeclared bool
	omittedDocuments     bool
	declaredSchemaHash   uint64
	declaredRows         []columnDeclaredRow
	declaredValueSlabs   [][]columnDeclaredValue
}

// ingestPrebuiltColumnBatch holds CPU-heavy columnar preparation work computed
// lock-free on parallel IngestFiles worker goroutines before handing off to the
// serial committer goroutine. Unlike PreparedInsertBatch, it is package-private
// to IngestFiles and publishes via the normal ordered column-publish path so it
// scales across arbitrarily large databases without 16K-row publication caps.
type ingestPrebuiltColumnBatch struct {
	meta               CollectionMeta
	ids                [][]byte
	documents          [][]byte
	omittedDocuments   bool
	entries            []noIndexBatchEntry
	retained           columnRetainedPayloadStorageDocuments
	typedBatch         *typedColumnAdapterPreparedBatch
	preparedTypedImage *preparedTypedColumnPartImage
	preparedRowAsset   *preparedColumnRowAssetImage
	walPayload         []byte
	walPayloadLease    *commandWALPayloadBufLease
	walDurability      backenddb.DurabilityMode
	prepareElapsed     time.Duration
	released           atomic.Bool
}

func (p *ingestPrebuiltColumnBatch) release() {
	if p == nil || !p.released.CompareAndSwap(false, true) {
		return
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
	p.ids = nil
	p.documents = nil
	p.omittedDocuments = false
	p.entries = nil
	p.retained = columnRetainedPayloadStorageDocuments{}
	p.typedBatch = nil
	p.preparedTypedImage = nil
	p.preparedRowAsset = nil
	p.walPayload = nil
	p.meta = CollectionMeta{}
}

func (c *Collection) canPrebuildIngestColumnBatch(meta CollectionMeta) bool {
	if c == nil || c.nativeJSON != nil || c.RLSEnabled() {
		return false
	}
	cfg := meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled ||
		normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatJSON ||
		len(meta.Indexes) != 0 || len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 ||
		cfg.RetainedPayload != ColumnRetainedPayloadNonColumn ||
		columnRetainedPayloadEffectiveEncoding(cfg) != ColumnRetainedPayloadEncodingSemanticStreamV1 {
		return false
	}
	if _, normalized := cosineNormalizedF32V1Definition(meta); normalized {
		return false
	}
	return true
}

func reconstructIngestPrebuiltDocuments(cfg ColumnStoreConfig, entries []noIndexBatchEntry, declaredRows []columnDeclaredRow) ([][]byte, [][]byte, error) {
	if len(entries) != len(declaredRows) {
		return nil, nil, errors.New("collections: ingest prebuilt omitted documents length mismatch")
	}
	outIDs := make([][]byte, len(entries))
	outDocs := make([][]byte, len(entries))
	var arena []byte
	for i := range entries {
		var err error
		var doc []byte
		arena, doc, err = reconstructColumnJSONDocumentProjectedInto(arena, cfg, nil, declaredRows[i].Values, nil, nil)
		if err != nil {
			return nil, nil, err
		}
		outIDs[i] = entries[i].id
		outDocs[i] = doc
	}
	return outIDs, outDocs, nil
}

func (c *Collection) prepareIngestColumnBatch(ids, documents [][]byte, maxWorkers int) (*ingestPrebuiltColumnBatch, error) {
	return c.prepareIngestColumnBatchWithOptions(ids, documents, maxWorkers, ingestColumnPrebuildOptions{})
}

func (c *Collection) prepareIngestColumnBatchWithOptions(ids, documents [][]byte, maxWorkers int, opts ingestColumnPrebuildOptions) (*ingestPrebuiltColumnBatch, error) {
	start := time.Now()
	meta := c.currentMeta()
	if !c.canPrebuildIngestColumnBatch(meta) {
		return nil, ErrPreparedInsertIneligible
	}
	cfg := meta.Options.ColumnStore
	rowCount := len(ids)
	omittedDocuments := opts.omittedDocuments
	if omittedDocuments {
		if len(documents) != rowCount {
			documents = make([][]byte, rowCount)
		}
	} else if len(documents) != rowCount {
		return nil, errors.New("collections: ingest prebuilt batch ids/documents length mismatch")
	}

	hasPreDecoded := len(opts.declaredRows) == rowCount && rowCount > 0
	if hasPreDecoded {
		if cfg.SchemaHash != opts.declaredSchemaHash || len(cfg.Columns) == 0 || len(opts.declaredRows[0].Values) != len(cfg.Columns) {
			if omittedDocuments {
				return nil, ErrPreparedInsertIneligible
			}
			hasPreDecoded = false
		}
	}
	if omittedDocuments && !hasPreDecoded {
		return nil, ErrPreparedInsertIneligible
	}

	entries := make([]noIndexBatchEntry, rowCount)
	presorted := true
	for i := 0; i < rowCount; i++ {
		if presorted && i > 0 && bytes.Compare(ids[i-1], ids[i]) > 0 {
			presorted = false
		}
	}

	var orderedDeclaredRows []columnDeclaredRow
	if presorted {
		for i := 0; i < rowCount; i++ {
			entries[i] = noIndexBatchEntry{id: ids[i], document: documents[i]}
		}
		if hasPreDecoded {
			orderedDeclaredRows = opts.declaredRows
		}
	} else {
		order := make([]int, rowCount)
		for i := range order {
			order[i] = i
		}
		sort.Slice(order, func(i, j int) bool { return bytes.Compare(ids[order[i]], ids[order[j]]) < 0 })
		if hasPreDecoded {
			orderedDeclaredRows = make([]columnDeclaredRow, rowCount)
		}
		for i, origIdx := range order {
			entries[i] = noIndexBatchEntry{id: ids[origIdx], document: documents[origIdx]}
			if hasPreDecoded {
				orderedDeclaredRows[i] = opts.declaredRows[origIdx]
			}
		}
	}
	for i := 1; i < len(entries); i++ {
		if bytes.Equal(entries[i-1].id, entries[i].id) {
			return nil, ErrDuplicateDocumentID
		}
	}

	if omittedDocuments && ((c.db != nil && c.db.CommandWALEnabled()) || (c.manager != nil && c.manager.changeStreamEnabled())) {
		recIDs, recDocs, recErr := reconstructIngestPrebuiltDocuments(*cfg, entries, orderedDeclaredRows)
		if recErr != nil {
			return nil, recErr
		}
		for i := range entries {
			entries[i].document = recDocs[i]
		}
		ids = recIDs
		documents = recDocs
		omittedDocuments = false
	}

	orderedIDs := make([][]byte, len(entries))
	orderedDocs := make([][]byte, len(entries))
	for i := range entries {
		orderedIDs[i] = entries[i].id
		orderedDocs[i] = entries[i].document
	}

	type prebuiltWALResult struct {
		payload    []byte
		lease      *commandWALPayloadBufLease
		durability backenddb.DurabilityMode
		err        error
	}
	var walDone chan prebuiltWALResult
	if c.db != nil && c.db.CommandWALEnabled() {
		walDurability := c.db.DurabilityMode()
		walName := meta.Name
		walDone = make(chan prebuiltWALResult, 1)
		go func() {
			docs := collectionDocumentsFromNoIndexEntries(entries)
			lease := acquireCommandWALPayloadBuf()
			payload, encodeErr := commitlog.EncodeCollectionInsertBatchByIDPayloadCompressedTo(lease.buf[:0], walName, docs)
			if encodeErr != nil {
				releaseCommandWALPayloadBuf(lease)
				lease = nil
			} else {
				lease.buf = payload
			}
			walDone <- prebuiltWALResult{payload: payload, lease: lease, durability: walDurability, err: encodeErr}
		}()
	}
	waitWAL := func() prebuiltWALResult {
		if walDone == nil {
			return prebuiltWALResult{}
		}
		res := <-walDone
		walDone = nil
		return res
	}
	defer func() {
		res := waitWAL()
		releaseCommandWALPayloadBuf(res.lease)
	}()

	var preDecodedSlabs [][]columnDeclaredValue
	if hasPreDecoded {
		preDecodedSlabs = opts.declaredValueSlabs
	}
	retained, err := prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsConstructionOptions(
		*cfg,
		orderedIDs,
		orderedDocs,
		0,
		false,
		maxWorkers,
		c.semanticStreamBlockIDAllocator(nil, nil),
		columnRetainedSemanticStreamV1PrepareOptions{
			trustedValidJSON:       opts.trustedValidJSON,
			allProjectedDeclared:   hasPreDecoded && opts.allProjectedDeclared,
			preDecodedDeclaredRows: orderedDeclaredRows,
			preDecodedValueSlabs:   preDecodedSlabs,
		},
	)
	if err != nil {
		return nil, err
	}

	var typedBatch *typedColumnAdapterPreparedBatch
	var preparedTypedImage *preparedTypedColumnPartImage
	var preparedRowAsset *preparedColumnRowAssetImage
	typedBatchOwned := false
	retainedOwned := false
	defer func() {
		if !typedBatchOwned {
			typedBatch.release()
		}
		if !retainedOwned {
			if retained.semanticStreamBlocks != nil {
				resetCollectionRunTable(retained.semanticStreamBlocks)
			}
			// On error, caller retains ownership of opts.declaredValueSlabs.
			if !hasPreDecoded && len(retained.declaredValueSlabs) > 0 {
				releaseColumnDeclaredValueSlabs(retained.declaredValueSlabs)
			}
		}
	}()
	if retained.declaredRowsReady && len(retained.declaredRows) == len(entries) {
		if columnStoreHasTypedColumnPartOwners(*cfg) {
			typedBatch, err = prepareTypedColumnPartBatchFromSource(*cfg, 0, newTypedColumnDeclaredRowSource(cfg.Columns, retained.declaredRows))
			if err != nil {
				return nil, err
			}
			preparedTypedImage, err = prepareTypedColumnPartImageFromPreparedBatch(typedBatch)
			if err != nil {
				return nil, err
			}
		}
		if cfg.AssetManager.Namespace != "" {
			rowAssetConfig := columnStoreRowAssetConfig(*cfg)
			rowAssetRows, releaseRows, projErr := projectColumnDeclaredRowsForColumnsPooled(cfg.Columns, rowAssetConfig.Columns, retained.declaredRows)
			if projErr != nil {
				return nil, projErr
			}
			preparedRowAsset, err = encodePreparedColumnRowAssetImage(columnPhysicalAssetEncodeInput{
				Collection: meta.Name,
				Namespace:  cfg.AssetManager.Namespace,
				Operation:  ColumnPublishOperationInsert,
				SchemaHash: cfg.SchemaHash,
				Columns:    rowAssetConfig.Columns,
				Rows:       rowAssetRows,
			})
			if releaseRows != nil {
				releaseRows()
			}
			if err != nil {
				return nil, err
			}
		}
	}

	walRes := waitWAL()
	if walRes.err != nil {
		return nil, walRes.err
	}

	typedBatchOwned = true
	retainedOwned = true
	return &ingestPrebuiltColumnBatch{
		meta:               preparedInsertSchemaMeta(meta),
		ids:                ids,
		documents:          documents,
		omittedDocuments:   omittedDocuments,
		entries:            entries,
		retained:           retained,
		typedBatch:         typedBatch,
		preparedTypedImage: preparedTypedImage,
		preparedRowAsset:   preparedRowAsset,
		walPayload:         walRes.payload,
		walPayloadLease:    walRes.lease,
		walDurability:      walRes.durability,
		prepareElapsed:     time.Since(start),
	}, nil
}

func (c *Collection) commitIngestPrebuiltColumnBatch(ctx context.Context, prebuilt *ingestPrebuiltColumnBatch, releaseFn func(*ingestPrebuiltColumnBatch)) (int64, PreparedInsertSealReceipt, error) {
	if prebuilt == nil {
		return 0, PreparedInsertSealReceipt{sealed: true}, nil
	}
	ids := prebuilt.ids
	docs := prebuilt.documents
	rowCount := int64(len(ids))

	var intent *backenddb.CommandWALIntent
	receiptReturned := false
	defer func() {
		if !receiptReturned && intent != nil {
			intent.ReleaseSealedReceipt()
		}
		if !prebuilt.released.Load() {
			if releaseFn != nil {
				releaseFn(prebuilt)
			} else {
				prebuilt.release()
			}
		}
	}()

	err := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		unlockSchema := c.lockCollectionSchemaRead()
		defer unlockSchema()
		admissionState := c.lockCollectionCommandWALAdmission()
		admission := &admissionState
		defer admission.unlock()

		if prebuilt.omittedDocuments &&
			((c.db != nil && c.db.CommandWALEnabled()) || (c.manager != nil && c.manager.changeStreamEnabled())) {
			if prebuilt.meta.Options.ColumnStore == nil {
				return errors.New("collections: ingest prebuilt missing schema for omitted document reconstruction")
			}
			recIDs, recDocs, recErr := reconstructIngestPrebuiltDocuments(*prebuilt.meta.Options.ColumnStore, prebuilt.entries, prebuilt.retained.declaredRows)
			if recErr != nil {
				return recErr
			}
			for i := range prebuilt.entries {
				prebuilt.entries[i].document = recDocs[i]
			}
			ids = recIDs
			docs = recDocs
			prebuilt.ids = recIDs
			prebuilt.documents = recDocs
			prebuilt.omittedDocuments = false
		}

		var err error
		if c.db != nil && c.db.CommandWALEnabled() {
			if prebuilt.walPayload != nil &&
				c.db.DurabilityMode() == prebuilt.walDurability &&
				c.currentMeta().Name == prebuilt.meta.Name {
				intent, err = c.db.NewTrustedCommandWALIntent(
					commitlog.CommandKindCollectionInsertBatchByID,
					commitlog.CommandScopeCollection,
					commitlog.PayloadFormatCollectionInsertBatchByIDV1,
					prebuilt.walPayload,
				)
			} else {
				intent, err = c.newCollectionInsertCommandWALIntent(collectionDocumentsFromNoIndexEntries(prebuilt.entries), nil, nil)
			}
			if err != nil {
				return err
			}
			if intent != nil {
				if err = intent.PrepareSealedReceipt(); err != nil {
					return err
				}
			}
		}

		_, err = c.insertBatchWithCommandWALIntentSchemaLocked(
			ids,
			docs,
			false,
			nil,
			intent,
			insertBatchExecutionOptions{
				admission:       admission,
				returnResultIDs: false,
				prebuilt:        prebuilt,
			},
		)
		return err
	}()
	if err != nil {
		if errors.Is(err, errIngestPrebuiltSchemaChanged) {
			if intent != nil {
				intent.ReleaseSealedReceipt()
				intent = nil
			}
			fallbackIDs, fallbackDocs := ids, docs
			if prebuilt.omittedDocuments {
				if prebuilt.meta.Options.ColumnStore == nil {
					prebuilt.release()
					return 0, PreparedInsertSealReceipt{}, errors.New("collections: ingest prebuilt missing schema for fallback reconstruction")
				}
				recIDs, recDocs, recErr := reconstructIngestPrebuiltDocuments(*prebuilt.meta.Options.ColumnStore, prebuilt.entries, prebuilt.retained.declaredRows)
				if recErr != nil {
					prebuilt.release()
					return 0, PreparedInsertSealReceipt{}, recErr
				}
				fallbackIDs, fallbackDocs = recIDs, recDocs
			}
			prebuilt.release()
			if _, fallbackErr := c.InsertBatchContext(ctx, fallbackIDs, fallbackDocs); fallbackErr != nil {
				return 0, PreparedInsertSealReceipt{}, fallbackErr
			}
			return rowCount, PreparedInsertSealReceipt{sealed: true}, nil
		}
		return 0, PreparedInsertSealReceipt{}, err
	}
	if intent != nil {
		receiptReturned = true
		return rowCount, PreparedInsertSealReceipt{receipt: intent.ExactSealedReceipt()}, nil
	}
	return rowCount, PreparedInsertSealReceipt{sealed: true}, nil
}
