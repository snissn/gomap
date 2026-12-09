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

// ingestPrebuiltColumnBatch holds CPU-heavy columnar preparation work computed
// lock-free on parallel IngestFiles worker goroutines before handing off to the
// serial committer goroutine. Unlike PreparedInsertBatch, it is package-private
// to IngestFiles and publishes via the normal ordered column-publish path so it
// scales across arbitrarily large databases without 16K-row publication caps.
type ingestPrebuiltColumnBatch struct {
	meta               CollectionMeta
	ids                [][]byte
	documents          [][]byte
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

func (c *Collection) prepareIngestColumnBatch(ids, documents [][]byte, maxWorkers int) (*ingestPrebuiltColumnBatch, error) {
	start := time.Now()
	meta := c.currentMeta()
	if !c.canPrebuildIngestColumnBatch(meta) {
		return nil, ErrPreparedInsertIneligible
	}
	cfg := meta.Options.ColumnStore
	entries := make([]noIndexBatchEntry, len(documents))
	presorted := true
	for i := range documents {
		entries[i] = noIndexBatchEntry{id: ids[i], document: documents[i]}
		if presorted && i > 0 && bytes.Compare(entries[i-1].id, entries[i].id) > 0 {
			presorted = false
		}
	}
	if !presorted {
		sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].id, entries[j].id) < 0 })
	}
	for i := 1; i < len(entries); i++ {
		if bytes.Equal(entries[i-1].id, entries[i].id) {
			return nil, ErrDuplicateDocumentID
		}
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

	retained, err := prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsConstructionWithAllocatorAndWorkers(
		*cfg,
		orderedIDs,
		orderedDocs,
		0,
		false,
		maxWorkers,
		c.semanticStreamBlockIDAllocator(nil, nil),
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
			if len(retained.declaredValueSlabs) > 0 {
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
	rowCount := int64(len(docs))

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
			prebuilt.release()
			if _, fallbackErr := c.InsertBatchContext(ctx, ids, docs); fallbackErr != nil {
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
