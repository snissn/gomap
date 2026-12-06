package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/workstats"
	"github.com/snissn/gomap/TreeDB/node"
)

var registerCommandWALReplayHandlersOnce sync.Once

func init() {
	RegisterCommandWALReplayHandlers()
}

// RegisterCommandWALReplayHandlers installs collection command-WAL replay
// handlers for binaries that want deterministic registration instead of relying
// on a package side-effect import before opening a command_wal_v2 directory.
func RegisterCommandWALReplayHandlers() {
	registerCommandWALReplayHandlersOnce.Do(func() {
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCompositeMutation, replayNativeJSONComposite, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONTxnPlanMarker})
		// Native preparation still uses ordinary replay's value-log and leaf-log setup.
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCollectionInsertBatchByID, replayCollectionInsertBatchByIDCommandWAL, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONInsertCommand})
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCollectionDeleteBatchByID, replayCollectionDeleteBatchByIDCommandWAL, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONTxnPlanMarker})
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCollectionUpdateBatchByID, replayCollectionUpdateBatchByIDCommandWAL, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONTxnPlanMarker})
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCollectionReplaceSourceByID, replayCollectionReplaceSourceByIDCommandWAL, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONTxnPlanMarker})
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCollectionRebuildVectorIndex, replayCollectionRebuildVectorIndexCommandWAL, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONTxnPlanMarker})
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCollectionRewriteTextIndex, replayCollectionRewriteTextIndexCommandWAL, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONTxnPlanMarker})
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCollectionTxnBatch, replayCollectionTxnBatchCommandWAL, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONTxnPlanMarker})
		backenddb.RegisterCommandWALReplayHandler(commitlog.CommandKindCollectionPersistPartitionLive, replayCollectionPersistPartitionLiveCommandWAL)
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCatalogIndexMutation, replayNativeIndexMutation, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONTxnPlanMarker})
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCatalogCreateCollection, replayCatalogCreateCollectionCommandWAL, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONCreateCommand})
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCatalogDropCollection, replayCatalogDropCollectionCommandWAL, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONTxnPlanMarker})
		backenddb.RegisterCommandWALReplayHandlerWithOptions(commitlog.CommandKindCatalogRenameCollection, replayCatalogRenameCollectionCommandWAL, backenddb.CommandWALReplayHandlerOptions{NeedsReplayLogSupport: true, NativePrepare: prepareNativeJSONTxnPlanMarker})
		backenddb.RegisterCommandWALReplayHandler(commitlog.CommandKindCollectionSplitVectorInsertV1, replaySplitVectorInsertCommandWALV1)
		backenddb.RegisterCommandWALReplayHandler(commitlog.CommandKindCollectionVectorPrepareV1, replayVectorPrepareCommandWALV1)
	})
}

// NewCommandWALReplayCollectionManager returns a collection manager for
// command-WAL replay and deterministic apply paths. It intentionally skips the
// backend publish-barrier and close-hook registrations used by public live
// managers so replay/apply can own those boundaries explicitly.
func NewCommandWALReplayCollectionManager(db *backenddb.DB) *CollectionManager {
	return newCollectionManager(db, collectionManagerOptions{})
}

func newCommandWALReplayCollectionManager(db *backenddb.DB) *CollectionManager {
	return newCollectionManager(db, collectionManagerOptions{skipChangeStreamRestore: true})
}

func (c *Collection) commandWALActive(intent *backenddb.CommandWALIntent) bool {
	return intent != nil || (c != nil && c.db != nil && c.db.CommandWALEnabled())
}

func (c *Collection) newCollectionInsertCommandWALIntent(docs []commitlog.CollectionDocument, replay *backenddb.CommandWALIntent, projection *trustedFloat32Projection) (*backenddb.CommandWALIntent, error) {
	if c == nil {
		return replay, nil
	}
	return c.newCollectionInsertCommandWALIntentForMeta(c.currentMeta(), docs, replay, projection)
}

const (
	commandWALPayloadPoolMaxCap = 8 << 20
	commandWALDocsPoolMaxCap    = 1 << 16
)

type commandWALPayloadBufLease struct {
	buf []byte
}

type commandWALDocsLease struct {
	docs []commitlog.CollectionDocument
}

var (
	commandWALPayloadBufPool sync.Pool
	commandWALDocsPool       sync.Pool
)

func acquireCommandWALPayloadBuf() *commandWALPayloadBufLease {
	if v := commandWALPayloadBufPool.Get(); v != nil {
		if lease, ok := v.(*commandWALPayloadBufLease); ok && lease != nil {
			lease.buf = lease.buf[:0]
			return lease
		}
	}
	return &commandWALPayloadBufLease{}
}

func releaseCommandWALPayloadBuf(lease *commandWALPayloadBufLease) {
	if lease == nil || cap(lease.buf) == 0 || cap(lease.buf) > commandWALPayloadPoolMaxCap {
		return
	}
	lease.buf = lease.buf[:0]
	commandWALPayloadBufPool.Put(lease)
}

func acquireCommandWALDocs(n int) *commandWALDocsLease {
	if v := commandWALDocsPool.Get(); v != nil {
		if lease, ok := v.(*commandWALDocsLease); ok && lease != nil {
			lease.docs = lease.docs[:0]
			if cap(lease.docs) < n {
				lease.docs = make([]commitlog.CollectionDocument, 0, n)
			}
			return lease
		}
	}
	return &commandWALDocsLease{docs: make([]commitlog.CollectionDocument, 0, n)}
}

func releaseCommandWALDocs(lease *commandWALDocsLease) {
	if lease == nil || cap(lease.docs) == 0 || cap(lease.docs) > commandWALDocsPoolMaxCap {
		return
	}
	clear(lease.docs[:cap(lease.docs)])
	lease.docs = lease.docs[:0]
	commandWALDocsPool.Put(lease)
}

func (c *Collection) newCollectionInsertCommandWALIntentForMeta(meta CollectionMeta, docs []commitlog.CollectionDocument, replay *backenddb.CommandWALIntent, projection *trustedFloat32Projection) (*backenddb.CommandWALIntent, error) {
	intent, _, err := c.newCollectionInsertCommandWALIntentForMetaWithPool(meta, docs, replay, projection, false)
	return intent, err
}

func (c *Collection) newCollectionInsertCommandWALIntentForMetaWithPool(meta CollectionMeta, docs []commitlog.CollectionDocument, replay *backenddb.CommandWALIntent, projection *trustedFloat32Projection, poolPayload bool) (*backenddb.CommandWALIntent, func(), error) {
	if replay != nil {
		return replay, nil, nil
	}
	if c == nil || c.db == nil || !c.db.CommandWALEnabled() {
		return nil, nil, nil
	}
	if projection != nil {
		p, err := typedCommandPayload(meta, docs, projection)
		if err != nil {
			return nil, nil, err
		}
		payload, err := commitlog.EncodeCollectionTypedBatchPayload(p)
		if err != nil {
			return nil, nil, err
		}
		intent, err := c.db.NewTrustedCommandWALIntent(commitlog.CommandKindCollectionInsertBatchByID, commitlog.CommandScopeCollection, commitlog.PayloadFormatCollectionTypedBatchByIDV1, payload)
		return intent, nil, err
	}
	compressWAL := c.db.DurabilityMode() == backenddb.DurabilityDurable
	if !poolPayload {
		var (
			payload []byte
			err     error
		)
		if compressWAL {
			payload, err = commitlog.EncodeCollectionInsertBatchByIDPayloadCompressed(meta.Name, docs)
		} else {
			payload, err = commitlog.EncodeCollectionInsertBatchByIDPayload(meta.Name, docs)
		}
		if err != nil {
			return nil, nil, err
		}
		intent, err := c.db.NewTrustedCommandWALIntent(
			commitlog.CommandKindCollectionInsertBatchByID,
			commitlog.CommandScopeCollection,
			commitlog.PayloadFormatCollectionInsertBatchByIDV1,
			payload,
		)
		return intent, nil, err
	}
	lease := acquireCommandWALPayloadBuf()
	var (
		payload []byte
		err     error
	)
	if compressWAL {
		payload, err = commitlog.EncodeCollectionInsertBatchByIDPayloadCompressedTo(lease.buf[:0], meta.Name, docs)
	} else {
		payload, err = commitlog.EncodeCollectionInsertBatchByIDPayloadTo(lease.buf[:0], meta.Name, docs)
	}
	if err != nil {
		releaseCommandWALPayloadBuf(lease)
		return nil, nil, err
	}
	lease.buf = payload
	intent, err := c.db.NewTrustedCommandWALIntent(
		commitlog.CommandKindCollectionInsertBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionInsertBatchByIDV1,
		payload,
	)
	if err != nil {
		releaseCommandWALPayloadBuf(lease)
		return nil, nil, err
	}
	return intent, func() { releaseCommandWALPayloadBuf(lease) }, nil
}

func (c *Collection) newCollectionDeleteCommandWALIntent(ids [][]byte, replay *backenddb.CommandWALIntent) (*backenddb.CommandWALIntent, error) {
	if replay != nil {
		return replay, nil
	}
	if c == nil || c.db == nil || !c.db.CommandWALEnabled() {
		return nil, nil
	}
	payload, err := commitlog.EncodeCollectionDeleteBatchByIDPayload(c.currentMeta().Name, ids)
	if err != nil {
		return nil, err
	}
	return c.db.NewTrustedCommandWALIntent(
		commitlog.CommandKindCollectionDeleteBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionDeleteBatchByIDV1,
		payload,
	)
}

func (c *Collection) newCollectionReplaceSourceCommandWALIntent(deleteIDs [][]byte, docs []commitlog.CollectionDocument, replay *backenddb.CommandWALIntent, projection *trustedFloat32Projection) (*backenddb.CommandWALIntent, error) {
	if replay != nil {
		return replay, nil
	}
	if c == nil || c.db == nil || !c.db.CommandWALEnabled() {
		return nil, nil
	}
	format := commitlog.PayloadFormatCollectionReplaceSourceByIDV1
	var payload []byte
	var err error
	if projection != nil && len(docs) != 0 {
		var typed commitlog.CollectionTypedBatchPayload
		typed, err = typedCommandPayload(c.currentMeta(), docs, projection)
		if err == nil {
			payload, err = commitlog.EncodeCollectionTypedSourcePayload(deleteIDs, typed)
		}
		format = commitlog.PayloadFormatCollectionTypedSourceByIDV1
	} else {
		payload, err = commitlog.EncodeCollectionReplaceSourceByIDPayload(c.currentMeta().Name, deleteIDs, docs)
	}
	if err != nil {
		return nil, err
	}
	return c.db.NewTrustedCommandWALIntent(
		commitlog.CommandKindCollectionReplaceSourceByID,
		commitlog.CommandScopeCollection,
		format,
		payload,
	)
}

func (c *Collection) newCollectionUpdateCommandWALIntent(docs []commitlog.CollectionDocument, replay *backenddb.CommandWALIntent) (*backenddb.CommandWALIntent, error) {
	if replay != nil {
		return replay, nil
	}
	if c == nil || c.db == nil || !c.db.CommandWALEnabled() {
		return nil, nil
	}
	payload, err := commitlog.EncodeCollectionUpdateBatchByIDPayload(c.currentMeta().Name, docs)
	if err != nil {
		return nil, err
	}
	return c.db.NewTrustedCommandWALIntent(
		commitlog.CommandKindCollectionUpdateBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
		payload,
	)
}

func (c *Collection) newCollectionUpdatePlanCommandWALIntent(plan *updateBatchPlan) (*backenddb.CommandWALIntent, error) {
	if plan.typedProjection == nil {
		return c.newCollectionUpdateCommandWALIntent(plan.commandWALDocuments, nil)
	}
	payload, err := typedCommandPayload(plan.meta, plan.commandWALDocuments, plan.typedProjection)
	if err != nil {
		return nil, err
	}
	raw, err := commitlog.EncodeCollectionTypedBatchPayload(payload)
	if err != nil {
		return nil, err
	}
	return c.db.NewTrustedCommandWALIntent(commitlog.CommandKindCollectionUpdateBatchByID, commitlog.CommandScopeCollection, commitlog.PayloadFormatCollectionTypedBatchByIDV1, raw)
}

func (c *Collection) newCollectionRebuildVectorIndexCommandWALIntent(indexName string, replay *backenddb.CommandWALIntent) (*backenddb.CommandWALIntent, error) {
	if replay != nil {
		return replay, nil
	}
	if c == nil || c.db == nil || !c.db.CommandWALEnabled() {
		return nil, nil
	}
	payload, err := commitlog.EncodeCollectionRebuildVectorIndexPayload(c.currentMeta().Name, indexName)
	if err != nil {
		return nil, err
	}
	return c.db.NewCommandWALIntent(
		commitlog.CommandKindCollectionRebuildVectorIndex,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionRebuildVectorIndexV1,
		payload,
	)
}

func (c *Collection) newCollectionRewriteTextIndexCommandWALIntent(indexName string, opts TextIndexRewriteOptions, replay *backenddb.CommandWALIntent) (*backenddb.CommandWALIntent, error) {
	if replay != nil {
		return replay, nil
	}
	if c == nil || c.db == nil || !c.db.CommandWALEnabled() {
		return nil, nil
	}
	payload, err := commitlog.EncodeCollectionRewriteTextIndexPayload(commitlog.CollectionRewriteTextIndexPayload{
		Collection:             c.currentMeta().Name,
		IndexName:              indexName,
		TargetPostingsPerBlock: opts.TargetPostingsPerBlock,
		Force:                  opts.Force,
		DisableTombstonePurge:  opts.DisableTombstonePurge,
	})
	if err != nil {
		return nil, err
	}
	return c.db.NewCommandWALIntent(
		commitlog.CommandKindCollectionRewriteTextIndex,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionRewriteTextIndexV1,
		payload,
	)
}

func (c *Collection) newCollectionPersistPartitionLiveCommandWALIntent(indexName string, replay *backenddb.CommandWALIntent) (*backenddb.CommandWALIntent, error) {
	if replay != nil {
		return replay, nil
	}
	if c == nil || c.db == nil || !c.db.CommandWALEnabled() {
		return nil, nil
	}
	payload, err := commitlog.EncodeCollectionRebuildVectorIndexPayload(c.currentMeta().Name, indexName)
	if err != nil {
		return nil, err
	}
	return c.db.NewCommandWALIntent(
		commitlog.CommandKindCollectionPersistPartitionLive,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionRebuildVectorIndexV1,
		payload,
	)
}

func (m *CollectionManager) newCatalogCreateCollectionCommandWALIntent(meta CollectionMeta, replay *backenddb.CommandWALIntent) (*backenddb.CommandWALIntent, error) {
	if replay != nil {
		return replay, nil
	}
	if m == nil || m.db == nil || !m.db.CommandWALEnabled() {
		return nil, nil
	}
	payload, err := EncodeCatalogCreateCollectionCommandWALPayload(meta)
	if err != nil {
		return nil, err
	}
	return m.db.NewCommandWALIntent(
		commitlog.CommandKindCatalogCreateCollection,
		commitlog.CommandScopeCatalog,
		commitlog.PayloadFormatCatalogCreateCollectionV1,
		payload,
	)
}

// EncodeCatalogCreateCollectionCommandWALPayload returns the canonical local
// command-WAL payload used for catalog collection creates. R3a apply uses this
// as its lowering boundary before handing the pre-appended intent back to the
// normal catalog executor.
func EncodeCatalogCreateCollectionCommandWALPayload(meta CollectionMeta) ([]byte, error) {
	normalized, err := normalizeCollectionMeta(meta)
	if err != nil {
		return nil, err
	}
	encoded, err := encodeNormalizedCollectionMeta(normalized)
	if err != nil {
		return nil, err
	}
	return commitlog.EncodeCatalogCreateCollectionPayload(normalized.Name, encoded)
}

// CatalogCreateCollectionWireMaxBytesV1 bounds untrusted full-metadata create
// requests before JSON allocation. Metadata responses use their enclosing frame
// limits so durable schemas are never silently truncated to request limits.
const CatalogCreateCollectionWireMaxBytesV1 = 1 << 20

// DecodeCatalogCreateCollectionCommandWALPayload is the strict wire inverse of
// EncodeCatalogCreateCollectionCommandWALPayload. It deliberately does not replace
// historical WAL replay decoding: V7 wire peers must supply current canonical
// metadata, while old persisted records retain their existing compatibility.
func DecodeCatalogCreateCollectionCommandWALPayload(raw []byte, create bool) (CollectionMeta, error) {
	if create && len(raw) > CatalogCreateCollectionWireMaxBytesV1 {
		return CollectionMeta{}, errors.New("collections: catalog create wire payload exceeds bounded byte limit")
	}
	payload, err := commitlog.DecodeCatalogCreateCollectionPayload(raw)
	if err != nil {
		return CollectionMeta{}, err
	}
	metaJSON, err := decodeCollectionMetaEnvelope(payload.Metadata)
	if err != nil {
		return CollectionMeta{}, err
	}
	var disk collectionMetaDisk
	dec := json.NewDecoder(bytes.NewReader(metaJSON))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&disk); err != nil {
		return CollectionMeta{}, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return CollectionMeta{}, errors.New("collections: catalog create wire metadata has trailing JSON")
	}
	if disk.Version != collectionMetaVersion {
		return CollectionMeta{}, fmt.Errorf("collections: unsupported wire catalog metadata version %d", disk.Version)
	}
	if disk.Name != payload.Collection {
		return CollectionMeta{}, errors.New("collections: catalog create wire collection name mismatch")
	}
	if len(disk.Indexes) > 1<<16 || len(disk.VectorIndexes) > 1<<16 || len(disk.TextIndexes) > 1<<16 {
		return CollectionMeta{}, errors.New("collections: catalog create wire index count exceeds limit")
	}
	if !create {
		for _, def := range disk.VectorIndexes {
			if def.Strategy != VectorIndexStrategyColumnGraph {
				return CollectionMeta{}, fmt.Errorf("%w: stored vector index %q has retired or ambiguous strategy %q", backenddb.ErrNativeSemanticUnsupported, def.Name, def.Strategy)
			}
		}
	}
	rawMeta := CollectionMeta{Name: disk.Name, Options: disk.Options, Indexes: disk.Indexes, VectorIndexes: disk.VectorIndexes, TextIndexes: disk.TextIndexes}
	omittedSlots := preserveLegacyScalarU8CalibrationOnMeta(&rawMeta)
	meta, err := normalizeCollectionMeta(rawMeta)
	if err != nil {
		return CollectionMeta{}, err
	}
	// Canonical comparison also rejects duplicate JSON keys, case aliases and
	// normalization-changing input without another JSON schema/parser layer,
	// while accepting historical pre-promotion wire payloads that omitted
	// scalar_u8_calibration for legacy v1 indexes.
	if !matchesCanonicalCollectionMetaBytes(meta, payload.Metadata, omittedSlots) {
		return CollectionMeta{}, errors.New("collections: catalog create wire metadata is not canonical")
	}
	if create {
		if meta.Options.DataRootStoragePolicy == RootStoragePager || meta.Options.IndexStateStoragePolicy == RootStoragePager {
			return CollectionMeta{}, errors.New("collections: wire create does not support pager storage policy")
		}
		for _, index := range meta.Indexes {
			if index.StoragePolicy == RootStoragePager {
				return CollectionMeta{}, errors.New("collections: wire create does not support pager index storage policy")
			}
		}
		for _, index := range meta.TextIndexes {
			if index.StoragePolicy == RootStoragePager {
				return CollectionMeta{}, errors.New("collections: wire create does not support pager text index storage policy")
			}
		}
	}
	if meta.Options.ColumnStore != nil {
		if _, err := EncodeColumnStoreWireConfigV1(meta.Name, meta.Options.ColumnStore, create); err != nil {
			return CollectionMeta{}, err
		}
	}
	return meta, nil
}

func collectionDocumentsFromNoIndexEntries(entries []noIndexBatchEntry) []commitlog.CollectionDocument {
	docs := make([]commitlog.CollectionDocument, len(entries))
	for i := range entries {
		docs[i] = commitlog.CollectionDocument{
			ID:       entries[i].id,
			Document: entries[i].document,
		}
	}
	return docs
}

func columnWriteDocumentsFromNoIndexEntries(entries []noIndexBatchEntry) []columnWriteDocument {
	docs := make([]columnWriteDocument, len(entries))
	for i := range entries {
		docs[i] = columnWriteDocument{
			ID:       entries[i].id,
			Document: entries[i].document,
		}
	}
	return docs
}

func columnWriteDocumentsFromCommitLog(docs []commitlog.CollectionDocument) []columnWriteDocument {
	if len(docs) == 0 {
		return nil
	}
	out := make([]columnWriteDocument, len(docs))
	for i := range docs {
		out[i] = columnWriteDocument{
			ID:       docs[i].ID,
			Document: docs[i].Document,
		}
	}
	return out
}

func columnWriteDocumentsFromIDs(ids [][]byte) []columnWriteDocument {
	if len(ids) == 0 {
		return nil
	}
	docs := make([]columnWriteDocument, len(ids))
	for i := range ids {
		docs[i] = columnWriteDocument{ID: ids[i]}
	}
	return docs
}

func collectionDocumentsFromBatchInput(ids, documents [][]byte) ([]commitlog.CollectionDocument, error) {
	return collectionDocumentsFromBatchInputInto(nil, ids, documents)
}

func collectionDocumentsFromBatchInputInto(dst []commitlog.CollectionDocument, ids, documents [][]byte) ([]commitlog.CollectionDocument, error) {
	if len(ids) != len(documents) {
		return nil, fmt.Errorf("collections: command wal batch ids length mismatch: ids=%d documents=%d", len(ids), len(documents))
	}
	var docs []commitlog.CollectionDocument
	if cap(dst) >= len(ids) {
		docs = dst[:len(ids)]
	} else {
		docs = make([]commitlog.CollectionDocument, len(ids))
	}
	for i := range ids {
		docs[i] = commitlog.CollectionDocument{
			ID:       ids[i],
			Document: documents[i],
		}
	}
	return docs, nil
}

func collectionDocumentsFromInsertPlan(plan *insertBatchPlan, primaryRootName string) ([]commitlog.CollectionDocument, error) {
	return collectionDocumentsFromInsertPlanInto(nil, plan, primaryRootName)
}

func collectionDocumentsFromInsertPlanInto(dst []commitlog.CollectionDocument, plan *insertBatchPlan, primaryRootName string) ([]commitlog.CollectionDocument, error) {
	if plan == nil {
		return nil, fmt.Errorf("collections: missing insert plan for command wal")
	}
	if direct := plan.directBufferedInsert; direct != nil && direct.primaryRootName == primaryRootName {
		if len(direct.primaryEntries) != len(plan.resultIDs) {
			return nil, fmt.Errorf("collections: insert plan primary document count mismatch for command wal")
		}
		var docs []commitlog.CollectionDocument
		if cap(dst) >= len(direct.primaryEntries) {
			docs = dst[:0]
		} else {
			docs = make([]commitlog.CollectionDocument, 0, len(direct.primaryEntries))
		}
		for _, entry := range direct.primaryEntries {
			if entry.flags&node.FlagTombstone != 0 {
				return nil, fmt.Errorf("collections: insert plan tombstoned primary document for command wal")
			}
			docs = append(docs, commitlog.CollectionDocument{
				ID:       entry.key,
				Document: entry.value,
			})
		}
		return docs, nil
	}
	for _, run := range plan.runs {
		if run.name != primaryRootName {
			continue
		}
		var docs []commitlog.CollectionDocument
		if cap(dst) >= len(plan.resultIDs) {
			docs = dst[:0]
		} else {
			docs = make([]commitlog.CollectionDocument, 0, len(plan.resultIDs))
		}
		it := run.table.NewIterator(nil, nil)
		linear := true
		for _, id := range plan.resultIDs {
			var value []byte
			var flags byte
			var ok bool
			if linear {
				if it.Valid() && bytes.Equal(it.UnsafeKey(), id) {
					value, _, flags = it.UnsafeEntry()
					ok = true
					it.Next()
				} else {
					linear = false
				}
			}
			if !linear {
				value, _, flags, ok = run.table.GetEntry(id)
			}
			if !ok || flags&node.FlagTombstone != 0 {
				_ = it.Close()
				return nil, fmt.Errorf("collections: insert plan missing primary document for command wal")
			}
			docs = append(docs, commitlog.CollectionDocument{
				ID:       id,
				Document: value,
			})
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			return nil, err
		}
		_ = it.Close()
		return docs, nil
	}
	return nil, fmt.Errorf("collections: insert plan missing primary root for command wal")
}

func collectionDocumentsFromPreparedBatchUpdates(changed []preparedBatchUpdate) []commitlog.CollectionDocument {
	if len(changed) == 0 {
		return nil
	}
	docs := make([]commitlog.CollectionDocument, len(changed))
	for i := range changed {
		docs[i] = commitlog.CollectionDocument{
			ID:       changed[i].documentID,
			Document: changed[i].document,
		}
	}
	return docs
}

func collectionDocumentsFromBatchUpdateDocuments(changed []preparedBatchUpdate, documents [][]byte) []commitlog.CollectionDocument {
	if len(changed) == 0 {
		return nil
	}
	docs := make([]commitlog.CollectionDocument, len(changed))
	for i := range changed {
		docs[i] = commitlog.CollectionDocument{
			ID:       changed[i].documentID,
			Document: documents[i],
		}
	}
	return docs
}

func replayCollectionInsertBatchByIDCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()

	if env.PayloadFormat == commitlog.PayloadFormatCollectionTypedBatchByIDV1 {
		payload, err := commitlog.DecodeCollectionTypedBatchPayload(env.Payload)
		if err != nil {
			return err
		}
		intent, err := db.NewCommandWALReplayIntent(env)
		if err != nil {
			return err
		}
		collection, err := manager.openCollectionWithCommandWALIntent(payload.Collection, intent)
		if err != nil {
			return err
		}
		typedGraphPublicationReplayOpenHook.RLock()
		hook := typedGraphPublicationReplayOpenHook.fn
		typedGraphPublicationReplayOpenHook.RUnlock()
		if hook != nil {
			if err := hook(collection); err != nil {
				return err
			}
		}
		projection, ids, docs, err := typedProjectionFromPayload(collection.currentMeta(), payload)
		if err != nil {
			return err
		}
		_, err = collection.insertBatchWithCommandWALIntent(ids, docs, false, nil, intent, insertBatchExecutionOptions{returnResultIDs: true, trustedFloat32Projection: projection})
		if err != nil {
			return err
		}
		return collection.reconcileVectorPartitionLiveReplay(ids)
	}
	payload, err := commitlog.DecodeCollectionInsertBatchByIDPayload(env.Payload)
	if err != nil {
		return err
	}
	if len(payload.Documents) == 0 {
		intent, err := db.NewCommandWALReplayIntent(env)
		if err != nil {
			return err
		}
		return db.PublishCommandWALNoop(intent, false)
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	collection, err := manager.openCollectionWithCommandWALIntent(payload.Collection, intent)
	if err != nil {
		return err
	}
	ids := make([][]byte, len(payload.Documents))
	docs := make([][]byte, len(payload.Documents))
	for i := range payload.Documents {
		ids[i] = payload.Documents[i].ID
		docs[i] = payload.Documents[i].Document
	}
	_, err = collection.insertBatchWithCommandWALIntent(ids, docs, false, templateV1ReplayStoredDocumentEncoder(collection), intent, insertBatchExecutionOptions{returnResultIDs: true})
	if err != nil {
		return err
	}
	return collection.reconcileVectorPartitionLiveReplay(ids)
}

func replayCollectionDeleteBatchByIDCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()

	payload, err := commitlog.DecodeCollectionDeleteBatchByIDPayload(env.Payload)
	if err != nil {
		return err
	}
	if payload.Colocated != nil {
		return replayColocatedVectorMutationCommandWALV1(db, env, *payload.Colocated)
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	collection, err := manager.openCollectionWithCommandWALIntent(payload.Collection, intent)
	if err != nil {
		return err
	}
	_, err = collection.deleteBatchWithCommandWALIntent(payload.IDs, intent)
	if err != nil {
		return err
	}
	return collection.reconcileVectorPartitionLiveReplay(payload.IDs)
}

func replayCollectionReplaceSourceByIDCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()

	if env.PayloadFormat == commitlog.PayloadFormatCollectionSourceImportV2 {
		return replayCollectionSourceImportV2(db, manager, env)
	}
	if env.PayloadFormat == commitlog.PayloadFormatCollectionTypedSourceByIDV1 {
		payload, err := commitlog.DecodeCollectionTypedSourcePayload(env.Payload)
		if err != nil {
			return err
		}
		intent, err := db.NewCommandWALReplayIntent(env)
		if err != nil {
			return err
		}
		collection, err := manager.openCollectionWithCommandWALIntent(payload.Inserted.Collection, intent)
		if err != nil {
			return err
		}
		projection, ids, retained, err := typedProjectionFromPayload(collection.currentMeta(), payload.Inserted)
		if err != nil {
			return err
		}
		unlockSchema := collection.lockCollectionSchemaRead()
		defer unlockSchema()
		admissionState := collection.lockCollectionCommandWALAdmission()
		admission := &admissionState
		defer admission.unlock()
		_, err = collection.replaceSourceDocumentsAtomicSchemaLocked(nil, payload.DeleteIDs, ids, retained, intent, nil, projection, admission)
		if err != nil {
			return err
		}
		changedIDs := append(append(make([][]byte, 0, len(payload.DeleteIDs)+len(ids)), payload.DeleteIDs...), ids...)
		return collection.reconcileVectorPartitionLiveReplay(changedIDs)
	}
	payload, err := commitlog.DecodeCollectionReplaceSourceByIDPayload(env.Payload)
	if err != nil {
		return err
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	collection, err := manager.openCollectionWithCommandWALIntent(payload.Collection, intent)
	if err != nil {
		return err
	}
	ids := make([][]byte, len(payload.Documents))
	documents := make([][]byte, len(payload.Documents))
	for i := range payload.Documents {
		ids[i] = payload.Documents[i].ID
		documents[i] = payload.Documents[i].Document
	}
	unlockSchema := collection.lockCollectionSchemaRead()
	defer unlockSchema()
	admissionState := collection.lockCollectionCommandWALAdmission()
	admission := &admissionState
	defer admission.unlock()
	_, err = collection.replaceSourceDocumentsAtomicSchemaLocked(nil, payload.DeleteIDs, ids, documents, intent, nil, nil, admission)
	if err != nil {
		return err
	}
	changedIDs := append(append(make([][]byte, 0, len(payload.DeleteIDs)+len(ids)), payload.DeleteIDs...), ids...)
	return collection.reconcileVectorPartitionLiveReplay(changedIDs)
}

func replayCollectionUpdateBatchByIDCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()

	if env.PayloadFormat == commitlog.PayloadFormatCollectionTypedMetadataByIDV1 {
		payload, err := commitlog.DecodeCollectionTypedMetadataPayload(env.Payload)
		if err != nil {
			return err
		}
		workstats.Replay.TypedRowsDecoded.Add(uint64(len(payload.Documents)))
		intent, err := db.NewCommandWALReplayIntent(env)
		if err != nil {
			return err
		}
		collection, err := manager.openCollectionWithCommandWALIntent(payload.Collection, intent)
		if err != nil {
			return err
		}
		ids := make([][]byte, len(payload.Documents))
		for i, row := range payload.Documents {
			ids[i] = row.ID
		}
		_, err = collection.updateTypedMetadataByID(ids, nil, nil, 0, &payload, intent)
		return err
	}
	if env.PayloadFormat == commitlog.PayloadFormatCollectionTypedBatchByIDV1 {
		payload, err := commitlog.DecodeCollectionTypedBatchPayload(env.Payload)
		if err != nil {
			return err
		}
		intent, err := db.NewCommandWALReplayIntent(env)
		if err != nil {
			return err
		}
		collection, err := manager.openCollectionWithCommandWALIntent(payload.Collection, intent)
		if err != nil {
			return err
		}
		projection, ids, retained, err := typedProjectionFromPayload(collection.currentMeta(), payload)
		if err != nil {
			return err
		}
		_, _, err = collection.updateBatchOwnedItemsWithCommandWALIntent(typedReplacementItems(ids, retained, projection), updateBatchModeAny, intent)
		if err != nil {
			return err
		}
		return collection.reconcileVectorPartitionLiveReplay(ids)
	}
	payload, err := commitlog.DecodeCollectionUpdateBatchByIDPayload(env.Payload)
	if err != nil {
		return err
	}
	if payload.Colocated != nil {
		return replayColocatedVectorMutationCommandWALV1(db, env, *payload.Colocated)
	}
	if len(payload.Documents) == 0 {
		intent, err := db.NewCommandWALReplayIntent(env)
		if err != nil {
			return err
		}
		return db.PublishCommandWALNoop(intent, false)
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	collection, err := manager.openCollectionWithCommandWALIntent(payload.Collection, intent)
	if err != nil {
		return err
	}
	items := make([]updateBatchItem, len(payload.Documents))
	for i := range payload.Documents {
		doc := payload.Documents[i]
		items[i] = updateBatchItem{
			UpdateBatchItem: UpdateBatchItem{
				DocumentID: doc.ID,
				Update: func(replacement []byte) func([]byte) ([]byte, bool, error) {
					return func([]byte) ([]byte, bool, error) {
						return replacement, true, nil
					}
				}(doc.Document),
			},
			allowTemplateV1StoredDocument: true,
		}
	}
	_, _, err = collection.updateBatchOwnedItemsWithCommandWALIntent(items, updateBatchModeAny, intent)
	if err != nil {
		return err
	}
	ids := make([][]byte, len(payload.Documents))
	for i := range payload.Documents {
		ids[i] = payload.Documents[i].ID
	}
	return collection.reconcileVectorPartitionLiveReplay(ids)
}

func replayCollectionRebuildVectorIndexCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()

	payload, err := commitlog.DecodeCollectionRebuildVectorIndexPayload(env.Payload)
	if err != nil {
		return err
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	collection, err := manager.openCollectionWithCommandWALIntent(payload.Collection, intent)
	if err != nil {
		return err
	}
	if meta := collection.currentMeta(); nativeSourceImportMetaV2(meta) && meta.Options.ColumnStore.ActiveManifest != nil {
		return replayNativeVectorGraph(db, env, intent, meta, payload.IndexName)
	}
	_, err = collection.rebuildVectorIndexWithCommandWALIntent(payload.IndexName, intent)
	return err
}

func replayCollectionRewriteTextIndexCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	if env.PayloadFormat != commitlog.PayloadFormatCollectionRewriteTextIndexV1 {
		return fmt.Errorf("%w: unsupported collection text index rewrite payload format %d", commitlog.ErrCorrupt, env.PayloadFormat)
	}
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()

	payload, err := commitlog.DecodeCollectionRewriteTextIndexPayload(env.Payload)
	if err != nil {
		return err
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	collection, err := manager.openCollectionWithCommandWALIntent(payload.Collection, intent)
	if err != nil {
		return err
	}
	_, _, _, err = collection.rewriteTextIndexWithCommandWALIntent(
		context.Background(),
		payload.IndexName,
		textV2RewriteRunOptions{
			Rewrite: TextIndexRewriteOptions{
				TargetPostingsPerBlock: payload.TargetPostingsPerBlock,
				Force:                  payload.Force,
				DisableTombstonePurge:  payload.DisableTombstonePurge,
			},
		},
		intent,
	)
	return err
}

func replayCollectionPersistPartitionLiveCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()

	payload, err := commitlog.DecodeCollectionRebuildVectorIndexPayload(env.Payload)
	if err != nil {
		return err
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	collection, err := manager.openCollectionWithCommandWALIntent(payload.Collection, intent)
	if err != nil {
		return err
	}
	manifest, err := collection.activeVectorPartitionManifestForLiveRecoveryV1(context.Background(), payload.IndexName)
	if err != nil {
		return err
	}
	return collection.ensureVectorPartitionLiveBindingV1(context.Background(), manifest, intent)
}

func replayCatalogCreateCollectionCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()

	payload, err := commitlog.DecodeCatalogCreateCollectionPayload(env.Payload)
	if err != nil {
		return err
	}
	meta, err := decodeCollectionMeta(payload.Metadata)
	if err != nil {
		return err
	}
	if meta.Name != payload.Collection {
		return fmt.Errorf("collections: catalog create payload collection %q does not match metadata name %q", payload.Collection, meta.Name)
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	_, err = manager.createCollectionWithCommandWALIntent(meta, intent)
	return err
}

func templateV1ReplayStoredDocumentEncoder(collection *Collection) *TemplateV1Encoder {
	if collection == nil {
		return nil
	}
	if normalizedDocumentFormat(collection.currentMeta().Options.DocumentFormat) != DocumentFormatTemplateV1 {
		return nil
	}
	var learned [32]byte
	return &TemplateV1Encoder{
		ids:      map[[32]byte]uint64{learned: 1},
		scope:    templateV1EncoderScopeForCollection(collection),
		hasScope: true,
	}
}

func replayCollectionTxnBatchCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	batches, err := commitlog.DecodeCollectionTxnBatchPayload(env.Payload)
	if err != nil {
		return err
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()

	tx, err := manager.BeginTransaction(TransactionOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort() }()

	for _, b := range batches {
		for _, put := range b.Puts {
			if err := tx.putForReplay(b.Collection, put.ID, put.Document); err != nil {
				return err
			}
		}
		for _, delID := range b.Deletes {
			if _, err := tx.Delete(b.Collection, delID); err != nil {
				return err
			}
		}
	}
	return tx.commitWithCommandWALIntent(context.Background(), intent)
}
