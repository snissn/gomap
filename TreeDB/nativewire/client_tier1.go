package nativewire

import (
	"context"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

// CollectionRef identifies a target collection either by name or by an open
// CollectionHandle on the current connection.
type CollectionRef struct {
	Name      string
	Handle    CollectionHandle
	UseHandle bool
}

// CollectionNameRef returns a name-based CollectionRef.
func CollectionNameRef(name string) CollectionRef {
	return CollectionRef{Name: name}
}

// CollectionHandleRef returns a handle-based CollectionRef.
func CollectionHandleRef(handle CollectionHandle) CollectionRef {
	return CollectionRef{Handle: handle, UseHandle: true}
}

func appendCollectionRef(dst []byte, ref CollectionRef) []byte {
	if ref.UseHandle {
		return appendCollectionHandleRefPayload(dst, ref.Handle)
	}
	return appendCollectionNameRefPayload(dst, ref.Name)
}

func appendCollectionNameRef(dst []byte, name string) []byte {
	return appendCollectionNameRefPayload(dst, name)
}

// SetCompression configures the preferred frame compression codec to request
// during Hello. Call before Hello.
func (c *Client) SetCompression(codec CompressionCodec) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.requestedCompression = codec
	c.mu.Unlock()
}

// Compression returns the active negotiated wire-frame compression codec.
func (c *Client) Compression() CompressionCodec {
	if c == nil {
		return CompressionNone
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.activeCompression
}

func appendOptionalRetrySection(ctx context.Context, sections []iwire.Section) []iwire.Section {
	if k, ok := retryWriteKeyFromContext(ctx); ok {
		sections = append(sections, iwire.Section{
			ID:    iwire.SectionRetryWriteKey,
			Bytes: appendRetryWriteKey(nil, k),
		})
	}
	return sections
}

func appendOptionalAckSection(ack iwire.AckPolicy, sections []iwire.Section) []iwire.Section {
	if ack != 0 {
		sections = append(sections, iwire.Section{
			ID:    iwire.SectionAckPolicy,
			Bytes: appendVarintU64(nil, uint64(ack)),
		})
	}
	return sections
}

// DropCollection drops a collection by name on the server.
func (c *Client) DropCollection(ctx context.Context, name string) (bool, error) {
	sections := []iwire.Section{
		{ID: iwire.SectionCollectionRef, Bytes: appendCollectionNameRef(nil, name)},
	}
	sections = appendOptionalRetrySection(ctx, sections)
	resp, err := c.commandSections(ctx, iwire.CommandDropCollection, sections...)
	if err != nil {
		return false, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionResponseMeta)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	meta, err := decodeStringMap(raw)
	if err != nil {
		return false, err
	}
	if v, err := strconv.ParseUint(meta["catalog_version"], 10, 64); err == nil {
		c.catalogVersionPlusOne.Store(v + 1)
	}
	return meta["dropped"] == "true", nil
}

// DropCollectionsByPrefix drops all collections whose names start with prefix.
func (c *Client) DropCollectionsByPrefix(ctx context.Context, prefix string) ([]string, error) {
	sections := []iwire.Section{
		{ID: iwire.SectionCollectionRef, Bytes: appendCollectionNameRef(nil, prefix)},
	}
	sections = appendOptionalRetrySection(ctx, sections)
	resp, err := c.commandSections(ctx, iwire.CommandDropCollectionsByPrefix, sections...)
	if err != nil {
		return nil, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionResponseMeta)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	meta, err := decodeStringMap(raw)
	if err != nil {
		return nil, err
	}
	if v, err := strconv.ParseUint(meta["catalog_version"], 10, 64); err == nil {
		c.catalogVersionPlusOne.Store(v + 1)
	}
	if meta["dropped"] == "" {
		return nil, nil
	}
	return strings.Split(meta["dropped"], ","), nil
}

// RenameCollection renames collection from to to on the server, optionally
// dropping an existing target collection when dropTarget is true.
func (c *Client) RenameCollection(ctx context.Context, from, to string, dropTarget bool) error {
	sections := []iwire.Section{
		{ID: iwire.SectionCollectionRef, Bytes: appendCollectionNameRef(nil, from)},
		{ID: iwire.SectionTier1Payload, Bytes: appendRenameCollectionReq(nil, to, dropTarget)},
	}
	sections = appendOptionalRetrySection(ctx, sections)
	resp, err := c.commandSections(ctx, iwire.CommandRenameCollection, sections...)
	if err != nil {
		return err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionResponseMeta)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	meta, err := decodeStringMap(raw)
	if err != nil {
		return err
	}
	if v, err := strconv.ParseUint(meta["catalog_version"], 10, 64); err == nil {
		c.catalogVersionPlusOne.Store(v + 1)
	}
	return nil
}

// MutateDocument applies a format-native DocumentMutation to a single document
// by ID over the native-wire protocol.
func (c *Client) MutateDocument(ctx context.Context, ref CollectionRef, id []byte, mut collections.DocumentMutation, opts collections.MutateOptions) (collections.MutateResult, error) {
	payload := appendMutateDocumentsReq(nil, mutateDocumentsWireReq{
		ByID:          true,
		DocumentID:    id,
		Mutation:      mut,
		Upsert:        opts.Upsert,
		UpsertID:      id,
		UpsertIDValue: opts.UpsertIDValue,
	})
	sections := []iwire.Section{
		{ID: iwire.SectionCollectionRef, Bytes: appendCollectionRef(nil, ref)},
		{ID: iwire.SectionTier1Payload, Bytes: payload},
	}
	sections = appendOptionalRetrySection(ctx, sections)
	resp, err := c.commandSections(ctx, iwire.CommandMutateDocuments, sections...)
	if err != nil {
		return collections.MutateResult{}, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTier1Payload)
	if err != nil {
		return collections.MutateResult{}, err
	}
	if !ok {
		return collections.MutateResult{}, protocolError(iwire.ErrMalformedFrame, "mutate_documents response missing payload")
	}
	return decodeMutateResult(raw)
}

// MutateByFilter updates one or all documents matching filter over native-wire.
func (c *Client) MutateByFilter(ctx context.Context, ref CollectionRef, filter collections.DocumentFilter, mut collections.DocumentMutation, opts collections.MutateByFilterOptions) (collections.MutateResult, error) {
	payload := appendMutateDocumentsReq(nil, mutateDocumentsWireReq{
		ByID:          false,
		Filter:        filter,
		Mutation:      mut,
		Multi:         opts.Multi,
		Upsert:        opts.Upsert,
		UpsertID:      opts.UpsertID,
		UpsertIDValue: opts.UpsertIDValue,
		MaxScan:       opts.MaxScanDocuments,
		BatchSize:     opts.BatchSize,
	})
	sections := []iwire.Section{
		{ID: iwire.SectionCollectionRef, Bytes: appendCollectionRef(nil, ref)},
		{ID: iwire.SectionTier1Payload, Bytes: payload},
	}
	sections = appendOptionalRetrySection(ctx, sections)
	resp, err := c.commandSections(ctx, iwire.CommandMutateDocuments, sections...)
	if err != nil {
		return collections.MutateResult{}, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTier1Payload)
	if err != nil {
		return collections.MutateResult{}, err
	}
	if !ok {
		return collections.MutateResult{}, protocolError(iwire.ErrMalformedFrame, "mutate_documents response missing payload")
	}
	return decodeMutateResult(raw)
}

// DeleteByFilter deletes one or all documents matching filter over native-wire.
func (c *Client) DeleteByFilter(ctx context.Context, ref CollectionRef, filter collections.DocumentFilter, opts collections.DeleteByFilterOptions) (int64, error) {
	payload := appendDeleteByFilterReq(nil, deleteByFilterWireReq{
		Filter: filter,
		Opts:   opts,
	})
	sections := []iwire.Section{
		{ID: iwire.SectionCollectionRef, Bytes: appendCollectionRef(nil, ref)},
		{ID: iwire.SectionTier1Payload, Bytes: payload},
	}
	sections = appendOptionalRetrySection(ctx, sections)
	resp, err := c.commandSections(ctx, iwire.CommandDeleteByFilter, sections...)
	if err != nil {
		return 0, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTier1Payload)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, protocolError(iwire.ErrMalformedFrame, "delete_by_filter response missing payload")
	}
	r := tier1Reader{b: raw}
	return r.readVarint()
}

// FindAndModify atomically finds and removes, replaces, or mutates one document
// over native-wire.
func (c *Client) FindAndModify(ctx context.Context, ref CollectionRef, req collections.FindAndModifyRequest) (collections.FindAndModifyResult, error) {
	payload := appendFindAndModifyReq(nil, req)
	sections := []iwire.Section{
		{ID: iwire.SectionCollectionRef, Bytes: appendCollectionRef(nil, ref)},
		{ID: iwire.SectionTier1Payload, Bytes: payload},
	}
	sections = appendOptionalRetrySection(ctx, sections)
	resp, err := c.commandSections(ctx, iwire.CommandFindAndModify, sections...)
	if err != nil {
		return collections.FindAndModifyResult{}, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTier1Payload)
	if err != nil {
		return collections.FindAndModifyResult{}, err
	}
	if !ok {
		return collections.FindAndModifyResult{}, protocolError(iwire.ErrMalformedFrame, "find_and_modify response missing payload")
	}
	return decodeFindAndModifyResult(raw)
}

// RunCoveringIndexQuery executes a zero-row-read covering index query over native-wire.
func (c *Client) RunCoveringIndexQuery(ctx context.Context, ref CollectionRef, req collections.CoveringIndexQueryRequest) (collections.CoveringIndexQueryResult, error) {
	payload := appendCoveringIndexQueryReq(nil, req)
	resp, err := c.commandSections(ctx, iwire.CommandCoveringIndexQuery,
		iwire.Section{ID: iwire.SectionCollectionRef, Bytes: appendCollectionRef(nil, ref)},
		iwire.Section{ID: iwire.SectionTier1Payload, Bytes: payload},
	)
	if err != nil {
		return collections.CoveringIndexQueryResult{}, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTier1Payload)
	if err != nil {
		return collections.CoveringIndexQueryResult{}, err
	}
	if !ok {
		return collections.CoveringIndexQueryResult{}, protocolError(iwire.ErrMalformedFrame, "covering_index_query response missing payload")
	}
	return decodeCoveringIndexQueryResult(raw)
}

// EstimatedDocumentCount returns the key-only document count over native-wire.
func (c *Client) EstimatedDocumentCount(ctx context.Context, ref CollectionRef) (int64, error) {
	payload := appendCountDocumentsReq(nil, countDocumentsWireReq{EstimatedOnly: true})
	resp, err := c.commandSections(ctx, iwire.CommandCountDocuments,
		iwire.Section{ID: iwire.SectionCollectionRef, Bytes: appendCollectionRef(nil, ref)},
		iwire.Section{ID: iwire.SectionTier1Payload, Bytes: payload},
	)
	if err != nil {
		return 0, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTier1Payload)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, protocolError(iwire.ErrMalformedFrame, "count_documents response missing payload")
	}
	res, err := decodeCountResult(raw)
	return res.Count, err
}

// CountDocuments counts documents matching filter over native-wire.
func (c *Client) CountDocuments(ctx context.Context, ref CollectionRef, filter collections.DocumentFilter, opts collections.CountOptions) (collections.CountResult, error) {
	payload := appendCountDocumentsReq(nil, countDocumentsWireReq{
		Filter: filter,
		Opts:   opts,
	})
	resp, err := c.commandSections(ctx, iwire.CommandCountDocuments,
		iwire.Section{ID: iwire.SectionCollectionRef, Bytes: appendCollectionRef(nil, ref)},
		iwire.Section{ID: iwire.SectionTier1Payload, Bytes: payload},
	)
	if err != nil {
		return collections.CountResult{}, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTier1Payload)
	if err != nil {
		return collections.CountResult{}, err
	}
	if !ok {
		return collections.CountResult{}, protocolError(iwire.ErrMalformedFrame, "count_documents response missing payload")
	}
	return decodeCountResult(raw)
}

// Distinct returns distinct scalar values for field matching filter over native-wire.
func (c *Client) Distinct(ctx context.Context, ref CollectionRef, field string, filter collections.DocumentFilter, opts collections.DistinctOptions) (collections.DistinctResult, error) {
	payload := appendDistinctReq(nil, distinctWireReq{
		Field:  field,
		Filter: filter,
		Opts:   opts,
	})
	resp, err := c.commandSections(ctx, iwire.CommandDistinct,
		iwire.Section{ID: iwire.SectionCollectionRef, Bytes: appendCollectionRef(nil, ref)},
		iwire.Section{ID: iwire.SectionTier1Payload, Bytes: payload},
	)
	if err != nil {
		return collections.DistinctResult{}, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTier1Payload)
	if err != nil {
		return collections.DistinctResult{}, err
	}
	if !ok {
		return collections.DistinctResult{}, protocolError(iwire.ErrMalformedFrame, "distinct response missing payload")
	}
	return decodeDistinctResult(raw)
}

// EndRetrySessions evicts retryable write cache entries for the given sessions.
func (c *Client) EndRetrySessions(ctx context.Context, uuids [][16]byte) (int64, error) {
	payload := appendEndRetrySessionsReq(nil, uuids)
	resp, err := c.commandSections(ctx, iwire.CommandEndRetrySessions,
		iwire.Section{ID: iwire.SectionTier1Payload, Bytes: payload},
	)
	if err != nil {
		return 0, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTier1Payload)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, protocolError(iwire.ErrMalformedFrame, "end_retry_sessions response missing payload")
	}
	r := tier1Reader{b: raw}
	return r.readVarint()
}
