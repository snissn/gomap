package nativewire

import (
	"context"
	"encoding/binary"
	"errors"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

const maxDroppedEpochEntries = 4096

func (s *Server) droppedEpochFor(name string) (uint64, uint64, bool) {
	s.dropMu.RLock()
	epoch, ok := s.droppedEpochs[name]
	floor := s.droppedEpochFloor
	s.dropMu.RUnlock()
	return epoch, floor, ok
}

// reclaimDroppedEpochsLocked clears dropped-collection tombstones when no
// active connections remain. Caller must hold s.connMu.
func (s *Server) reclaimDroppedEpochsLocked() {
	s.dropMu.Lock()
	s.droppedEpochs = nil
	s.droppedEpochFloor = s.dropEpoch.Load()
	s.dropMu.Unlock()
}

func (s *Server) invalidateDroppedCollections(state *connState, names ...string) {
	epoch := s.dropEpoch.Add(1)
	if len(names) > 0 {
		s.dropMu.Lock()
		if len(s.droppedEpochs)+len(names) > maxDroppedEpochEntries {
			// Compact bounded tombstone map by raising droppedEpochFloor so
			// any pre-floor handle is invalidated conservatively without
			// unbounded map growth under long-lived connections.
			s.droppedEpochs = nil
			s.droppedEpochFloor = epoch
		} else {
			if s.droppedEpochs == nil {
				s.droppedEpochs = make(map[string]uint64, len(names))
			}
			for _, name := range names {
				s.droppedEpochs[name] = epoch
			}
		}
		s.dropMu.Unlock()
	}
	if state != nil {
		state.evictCollections(names...)
	}
	// Close only open cursors belonging to the dropped collections so unrelated
	// queries continue uninterrupted.
	if len(names) > 0 && s.cursorCount.Load() > 0 {
		closed := 0
		if len(names) == 1 {
			droppedName := names[0]
			s.cursorMu.Lock()
			for id, cursor := range s.cursors {
				if cursor == nil {
					delete(s.cursors, id)
					continue
				}
				if cursor.collection == droppedName {
					delete(s.cursors, id)
					closed++
				}
			}
			s.cursorMu.Unlock()
		} else {
			droppedSet := make(map[string]struct{}, len(names))
			for _, name := range names {
				droppedSet[name] = struct{}{}
			}
			s.cursorMu.Lock()
			for id, cursor := range s.cursors {
				if cursor == nil {
					delete(s.cursors, id)
					continue
				}
				if _, ok := droppedSet[cursor.collection]; ok {
					delete(s.cursors, id)
					closed++
				}
			}
			s.cursorMu.Unlock()
		}
		if closed > 0 {
			s.cursorCount.Add(-int64(closed))
			for i := 0; i < closed; i++ {
				s.counters.inc("cursors.closed_total")
			}
		}
	}
}

func (s *Server) admitMutationAckPolicy(sections []iwire.Section) (iwire.AckPolicy, error) {
	ack, err := s.requestedAckPolicy(sections)
	if err != nil {
		return 0, err
	}
	switch ack {
	case iwire.AckVisible, iwire.AckFlushed:
		return ack, nil
	case iwire.AckSynced:
		if err := s.admitSyncedAck(); err != nil {
			return 0, err
		}
		return ack, nil
	case iwire.AckRaftCommitted:
		return 0, protocolError(iwire.ErrDurabilityUnavailable, "raft_committed ack requires replicated cluster")
	default:
		return 0, protocolError(iwire.ErrInvalidCommand, "unsupported ack policy %d", ack)
	}
}

func (s *Server) satisfyMutationAckPolicy(sections []iwire.Section, col *collections.Collection) (bool, error) {
	ack, err := s.requestedAckPolicy(sections)
	if err != nil {
		return false, err
	}
	return s.satisfyMutationAckPolicyValue(ack, col)
}

func (s *Server) satisfyMutationAckPolicyValue(ack iwire.AckPolicy, col *collections.Collection) (bool, error) {
	switch ack {
	case iwire.AckVisible:
		return false, nil
	case iwire.AckFlushed:
		if col != nil {
			if err := col.Flush(); err != nil {
				return false, err
			}
		} else if s.collections != nil {
			if err := s.collections.FlushAll(); err != nil {
				return false, err
			}
		}
		return false, nil
	case iwire.AckSynced:
		if col != nil {
			if err := col.Flush(); err != nil {
				return false, err
			}
		} else if s.collections != nil {
			if err := s.collections.FlushAll(); err != nil {
				return false, err
			}
		}
		if err := s.admitSyncedAck(); err != nil {
			return false, err
		}
		if err := s.checkpointStorage(); err != nil {
			return false, metadataWrap(err)
		}
		return true, nil
	case iwire.AckRaftCommitted:
		return false, protocolError(iwire.ErrDurabilityUnavailable, "raft_committed ack requires replicated cluster")
	default:
		return false, protocolError(iwire.ErrInvalidCommand, "unsupported ack policy %d", ack)
	}
}

func (s *Server) requestedAckPolicy(sections []iwire.Section) (iwire.AckPolicy, error) {
	raw, ok, err := singletonSection(sections, iwire.SectionAckPolicy)
	if err != nil {
		return 0, err
	}
	if !ok {
		return s.defaultAckPolicy, nil
	}
	v, n := binary.Uvarint(raw)
	if n <= 0 || n != len(raw) {
		return 0, protocolError(iwire.ErrMalformedFrame, "invalid ack_policy")
	}
	return iwire.AckPolicy(v), nil
}

func (s *Server) handleDropCollection(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	var (
		rawRef []byte
		hasRef bool
		rawAck []byte
		hasAck bool
	)
	for _, sec := range sections {
		switch sec.ID {
		case iwire.SectionCollectionRef:
			if hasRef {
				return nil, protocolError(iwire.ErrInvalidCommand, "duplicate singleton section %d", iwire.SectionCollectionRef)
			}
			rawRef = sec.Bytes
			hasRef = true
		case iwire.SectionAckPolicy:
			if hasAck {
				return nil, protocolError(iwire.ErrInvalidCommand, "duplicate singleton section %d", iwire.SectionAckPolicy)
			}
			rawAck = sec.Bytes
			hasAck = true
		}
	}
	ack := s.defaultAckPolicy
	if hasAck {
		v, n := binary.Uvarint(rawAck)
		if n <= 0 || n != len(rawAck) {
			return nil, protocolError(iwire.ErrMalformedFrame, "invalid ack_policy")
		}
		ack = iwire.AckPolicy(v)
	}
	switch ack {
	case iwire.AckVisible, iwire.AckFlushed:
	case iwire.AckSynced:
		if err := s.admitSyncedAck(); err != nil {
			return nil, err
		}
	case iwire.AckRaftCommitted:
		return nil, protocolError(iwire.ErrDurabilityUnavailable, "raft_committed ack requires replicated cluster")
	default:
		return nil, protocolError(iwire.ErrInvalidCommand, "unsupported ack policy %d", ack)
	}
	if !hasRef {
		return nil, protocolError(iwire.ErrInvalidCommand, "drop_collection missing collection_ref")
	}
	s.metadataMu.Lock()
	defer s.metadataMu.Unlock()
	name, _, err := decodeCollectionRef(state, rawRef)
	if err != nil {
		return nil, err
	}
	dropped, err := s.collections.DropCollection(name)
	if err != nil {
		return nil, metadataWrap(err)
	}
	if dropped {
		s.catalogVersion.Add(1)
		s.invalidateDroppedCollections(state, name)
	}
	if _, err := s.satisfyMutationAckPolicyValue(ack, nil); err != nil {
		return nil, err
	}
	var dst []byte
	if state != nil {
		dst = state.denseMeta[:0]
	}
	dst = appendDropCollectionMeta(dst, dropped, s.catalogVersion.Load())
	if state != nil {
		state.denseMeta = dst
	}
	return []iwire.Section{{
		ID:    iwire.SectionResponseMeta,
		Bytes: dst,
	}}, nil
}

func appendDropCollectionMeta(dst []byte, dropped bool, catalogVersion uint64) []byte {
	var numBuf [24]byte
	versionBytes := strconv.AppendUint(numBuf[:0], catalogVersion, 10)
	droppedStr := "false"
	if dropped {
		droppedStr = "true"
	}
	// Sorted key order matching appendStringMap: "catalog_version", "dropped".
	dst = binary.AppendUvarint(dst, 2)
	dst = appendString(dst, "catalog_version")
	dst = binary.AppendUvarint(dst, uint64(len(versionBytes)))
	dst = append(dst, versionBytes...)
	dst = appendString(dst, "dropped")
	dst = appendString(dst, droppedStr)
	return dst
}

func (s *Server) handleDropCollectionsByPrefix(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	ack, err := s.admitMutationAckPolicy(sections)
	if err != nil {
		return nil, err
	}
	rawRef, ok, err := singletonSection(sections, iwire.SectionCollectionRef)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "drop_collections_by_prefix missing collection_ref")
	}
	s.metadataMu.Lock()
	defer s.metadataMu.Unlock()
	prefix, _, err := decodeCollectionRef(state, rawRef)
	if err != nil {
		return nil, err
	}
	dropped, err := s.collections.DropCollectionsByPrefix(prefix)
	if err != nil {
		return nil, metadataWrap(err)
	}
	if len(dropped) > 0 {
		s.catalogVersion.Add(1)
		s.invalidateDroppedCollections(state, dropped...)
	}
	if _, err := s.satisfyMutationAckPolicyValue(ack, nil); err != nil {
		return nil, err
	}
	return []iwire.Section{{
		ID: iwire.SectionResponseMeta,
		Bytes: appendStringMap(nil, map[string]string{
			"dropped":         strings.Join(dropped, ","),
			"dropped_count":   strconv.Itoa(len(dropped)),
			"catalog_version": strconv.FormatUint(s.catalogVersion.Load(), 10),
		}),
	}}, nil
}

const renameCollectionPayloadVersion = uint64(1)

func appendRenameCollectionReq(dst []byte, to string, dropTarget bool) []byte {
	dst = binary.AppendUvarint(dst, renameCollectionPayloadVersion)
	dst = appendString(dst, to)
	if dropTarget {
		dst = append(dst, 1)
	} else {
		dst = append(dst, 0)
	}
	return dst
}

func decodeRenameCollectionReq(src []byte) (to string, dropTarget bool, err error) {
	r := tier1Reader{b: src}
	ver, err := r.readUvarint()
	if err != nil {
		return "", false, err
	}
	if ver != renameCollectionPayloadVersion {
		return "", false, protocolError(iwire.ErrUnsupportedVersion, "rename_collection payload version %d", ver)
	}
	toBytes, err := r.readBytes()
	if err != nil {
		return "", false, err
	}
	dropByte, err := r.readByte()
	if err != nil {
		return "", false, err
	}
	if dropByte > 1 || r.off != len(r.b) {
		return "", false, protocolError(iwire.ErrMalformedFrame, "invalid rename_collection payload")
	}
	return string(toBytes), dropByte == 1, nil
}

func (s *Server) handleRenameCollection(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	ack, err := s.admitMutationAckPolicy(sections)
	if err != nil {
		return nil, err
	}
	rawRef, ok, err := singletonSection(sections, iwire.SectionCollectionRef)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "rename_collection missing collection_ref")
	}
	rawPayload, ok, err := singletonSection(sections, iwire.SectionTier1Payload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "rename_collection missing tier1_payload")
	}
	to, dropTarget, err := decodeRenameCollectionReq(rawPayload)
	if err != nil {
		return nil, err
	}
	s.metadataMu.Lock()
	defer s.metadataMu.Unlock()
	from, _, err := decodeCollectionRef(state, rawRef)
	if err != nil {
		return nil, err
	}
	if err := s.collections.RenameCollection(from, to, dropTarget); err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, protocolError(iwire.ErrCollectionNotFound, "%v", err)
		}
		if errors.Is(err, collections.ErrCollectionExists) {
			return nil, protocolError(iwire.ErrInvalidCommand, "%v", err)
		}
		if errors.Is(err, collections.ErrRenameCollectionUnsupported) {
			return nil, protocolError(iwire.ErrUnsupportedFeature, "%v", err)
		}
		return nil, metadataWrap(err)
	}
	s.catalogVersion.Add(1)
	s.invalidateDroppedCollections(state, from, to)
	if _, err := s.satisfyMutationAckPolicyValue(ack, nil); err != nil {
		return nil, err
	}
	return []iwire.Section{{
		ID: iwire.SectionResponseMeta,
		Bytes: appendStringMap(nil, map[string]string{
			"catalog_version": strconv.FormatUint(s.catalogVersion.Load(), 10),
		}),
	}}, nil
}

func (s *Server) handleMutateDocuments(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	ack, err := s.admitMutationAckPolicy(sections)
	if err != nil {
		return nil, err
	}
	colName, col, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	payload, ok, err := singletonSection(sections, iwire.SectionTier1Payload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "mutate_documents missing tier1_payload")
	}
	req, err := decodeMutateDocumentsReq(payload)
	if err != nil {
		return nil, err
	}
	if req.Upsert {
		maxResp := int64(s.limits.MaxFrameSize) - int64(iwire.FrameHeaderLenV1)
		if s.limits.MaxSectionLen > 0 && int64(s.limits.MaxSectionLen) < maxResp {
			maxResp = int64(s.limits.MaxSectionLen)
		}
		upsertIDLen := len(req.UpsertID)
		if req.ByID {
			upsertIDLen = len(req.DocumentID)
		}
		if int64(upsertIDLen)+64 > maxResp {
			return nil, protocolError(iwire.ErrResourceExhausted, "response frame budget exhausted before mutate_documents upsert")
		}
	}
	var res collections.MutateResult
	if req.ByID && !req.Upsert {
		if combinedRes, combined := defaultMutateCombiner.run(s, mutateCombineRequest{
			collectionName: colName,
			collection:     col,
			docID:          req.DocumentID,
			mutation:       req.Mutation,
			ack:            ack,
		}); combined {
			if combinedRes.err != nil {
				return nil, combinedRes.err
			}
			var resBuf [64]byte
			resPayload := appendMutateResult(resBuf[:0], combinedRes.res)
			return iwire.AppendSection(state.responseScratch(), iwire.Section{
				ID:    iwire.SectionTier1Payload,
				Bytes: resPayload,
			})
		}
	}
	if req.ByID {
		res, err = col.MutateDocument(req.DocumentID, req.Mutation, collections.MutateOptions{
			Upsert:        req.Upsert,
			UpsertIDValue: req.UpsertIDValue,
		})
	} else {
		res, err = col.MutateByFilter(ctx, req.Filter, req.Mutation, collections.MutateByFilterOptions{
			Multi:            req.Multi,
			Upsert:           req.Upsert,
			UpsertID:         req.UpsertID,
			UpsertIDValue:    req.UpsertIDValue,
			MaxScanDocuments: req.MaxScan,
			BatchSize:        req.BatchSize,
		})
	}
	if err != nil {
		return nil, err
	}
	if _, err := s.satisfyMutationAckPolicyValue(ack, col); err != nil {
		return nil, err
	}
	var resBuf [64]byte
	resPayload := appendMutateResult(resBuf[:0], res)
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTier1Payload,
		Bytes: resPayload,
	})
}

func (s *Server) handleDeleteByFilter(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	ack, err := s.admitMutationAckPolicy(sections)
	if err != nil {
		return nil, err
	}
	_, col, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	payload, ok, err := singletonSection(sections, iwire.SectionTier1Payload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "delete_by_filter missing tier1_payload")
	}
	req, err := decodeDeleteByFilterReq(payload)
	if err != nil {
		return nil, err
	}
	deleted, err := col.DeleteByFilter(ctx, req.Filter, req.Opts)
	if err != nil {
		return nil, err
	}
	if _, err := s.satisfyMutationAckPolicyValue(ack, col); err != nil {
		return nil, err
	}
	var varintBuf [16]byte
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTier1Payload,
		Bytes: appendVarintI64(varintBuf[:0], deleted),
	})
}

func (s *Server) maxFindAndModifyDocumentBytes(req collections.FindAndModifyRequest) (int, error) {
	maxPayload := int64(s.limits.MaxFrameSize) - int64(iwire.FrameHeaderLenV1) - 16
	if s.limits.MaxSectionLen > 0 && int64(s.limits.MaxSectionLen) < maxPayload {
		maxPayload = int64(s.limits.MaxSectionLen)
	}
	// appendFindAndModifyResult writes 1-byte flags + uvarint(len(UpsertedID)) +
	// UpsertedID + uvarint(len(Document)) + Document.
	overhead := int64(1 + 10 + 10)
	if req.Upsert {
		upsertIDLen := len(req.UpsertID)
		if upsertIDLen == 0 {
			upsertIDLen = len(req.DocumentID)
		}
		overhead += int64(upsertIDLen)
	}
	budget := maxPayload - overhead
	if budget <= 0 {
		return 0, protocolError(iwire.ErrResourceExhausted, "response frame budget exhausted before find_and_modify")
	}
	if budget > int64(maxInt) {
		budget = int64(maxInt)
	}
	return int(budget), nil
}

func (s *Server) handleFindAndModify(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	ack, err := s.admitMutationAckPolicy(sections)
	if err != nil {
		return nil, err
	}
	_, col, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	payload, ok, err := singletonSection(sections, iwire.SectionTier1Payload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "find_and_modify missing tier1_payload")
	}
	req, err := decodeFindAndModifyReq(payload)
	if err != nil {
		return nil, err
	}
	serverBudget, err := s.maxFindAndModifyDocumentBytes(req)
	if err != nil {
		return nil, err
	}
	if req.MaxResponseBytes <= 0 || req.MaxResponseBytes > serverBudget {
		req.MaxResponseBytes = serverBudget
	}
	res, err := col.FindAndModify(ctx, req)
	if err != nil {
		return nil, err
	}
	if _, err := s.satisfyMutationAckPolicyValue(ack, col); err != nil {
		return nil, err
	}
	resPayload := appendFindAndModifyResult(nil, res)
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTier1Payload,
		Bytes: resPayload,
	})
}

func (s *Server) handleCoveringIndexQuery(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	_, col, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	payload, ok, err := singletonSection(sections, iwire.SectionTier1Payload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "covering_index_query missing tier1_payload")
	}
	req, err := decodeCoveringIndexQueryReq(payload)
	if err != nil {
		return nil, err
	}
	res, err := col.RunCoveringIndexQuery(ctx, req)
	if err != nil {
		return nil, err
	}
	resPayload := appendCoveringIndexQueryResult(nil, res)
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTier1Payload,
		Bytes: resPayload,
	})
}

func (s *Server) handleCountDocuments(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	_, col, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	payload, ok, err := singletonSection(sections, iwire.SectionTier1Payload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "count_documents missing tier1_payload")
	}
	req, err := decodeCountDocumentsReq(payload)
	if err != nil {
		return nil, err
	}
	var res collections.CountResult
	if req.EstimatedOnly {
		n, err := col.EstimatedDocumentCount()
		if err != nil {
			return nil, err
		}
		res = collections.CountResult{Count: n, Covering: true}
	} else {
		res, err = col.CountDocuments(ctx, req.Filter, req.Opts)
		if err != nil {
			return nil, err
		}
	}
	resPayload := appendCountResult(nil, res)
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTier1Payload,
		Bytes: resPayload,
	})
}

func (s *Server) handleDistinct(ctx context.Context, state *connState, sections []iwire.Section) ([]byte, error) {
	_, col, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	payload, ok, err := singletonSection(sections, iwire.SectionTier1Payload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "distinct missing tier1_payload")
	}
	req, err := decodeDistinctReq(payload)
	if err != nil {
		return nil, err
	}
	res, err := col.Distinct(ctx, req.Field, req.Filter, req.Opts)
	if err != nil {
		return nil, err
	}
	resPayload := appendDistinctResult(nil, res)
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTier1Payload,
		Bytes: resPayload,
	})
}

func (s *Server) handleEndRetrySessions(state *connState, sections []iwire.Section) ([]byte, error) {
	payload, ok, err := singletonSection(sections, iwire.SectionTier1Payload)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrInvalidCommand, "end_retry_sessions missing tier1_payload")
	}
	uuids, err := decodeEndRetrySessionsReq(payload)
	if err != nil {
		return nil, err
	}
	removed := s.retryCache.EndSessions(uuids)
	return iwire.AppendSection(state.responseScratch(), iwire.Section{
		ID:    iwire.SectionTier1Payload,
		Bytes: appendVarintI64(nil, int64(removed)),
	})
}

func retryWriteKeySectionFromSections(sections []iwire.Section) (RetryWriteKey, bool, error) {
	raw, ok, err := singletonSection(sections, iwire.SectionRetryWriteKey)
	if err != nil || !ok {
		return RetryWriteKey{}, false, err
	}
	k, err := decodeRetryWriteKey(raw)
	if err != nil {
		return RetryWriteKey{}, false, err
	}
	return k, true, nil
}
