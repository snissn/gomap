package nativewire

import (
	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

func (s *Server) handleCreateCollection(sections []iwire.Section) ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	if err := s.rejectClusterLocalMutation("create_collection"); err != nil {
		return nil, err
	}
	s.metadataMu.Lock()
	defer s.metadataMu.Unlock()
	replay, remember, err := s.beginMetadataIdempotency(iwire.CommandCreateCollection, sections)
	if err != nil || replay != nil {
		return replay, err
	}
	if err := s.checkCatalogGuard(sections); err != nil {
		return nil, err
	}
	raw, err := metadataSection(sections, iwire.SectionCollectionMeta)
	if err != nil {
		return nil, err
	}
	meta, err := decodeCollectionMetaForPurpose(raw, true)
	if err != nil {
		return nil, err
	}
	meta, err = normalizeClientCollectionMeta(meta)
	if err != nil {
		return nil, err
	}
	// Enforce required storage policy for nativewire-created collections.
	meta.Options.DataRootStoragePolicy = collections.RootStorageFast
	meta.Options.IndexStateStoragePolicy = collections.RootStorageFast
	for i := range meta.Indexes {
		meta.Indexes[i].StoragePolicy = collections.RootStorageFast
	}

	if debugLoggingEnabled() {
		logDebug("handleCreateCollection: creating collection with dataPolicy=%s indexPolicy=%s", meta.Options.DataRootStoragePolicy, meta.Options.IndexStateStoragePolicy)
	}

	created, alreadyExisted, err := s.collections.CreateCollectionWithStatus(meta)
	if err != nil {
		if debugLoggingEnabled() {
			logDebug("handleCreateCollection: CreateCollection failed: %v", err)
		}
		return nil, metadataWrap(err)
	}
	if !alreadyExisted {
		s.catalogVersion.Add(1)
	}
	if debugLoggingEnabled() {
		logDebug("handleCreateCollection: CreateCollection success")
	}
	encoded, err := encodeCollectionMeta(*created)
	if err != nil {
		return nil, err
	}
	return remember([]iwire.Section{{ID: iwire.SectionCollectionMeta, Bytes: encoded}}), nil
}

func (s *Server) handleListCollections() ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	metas, err := s.collections.ListCollections()
	if err != nil {
		return nil, metadataWrap(err)
	}
	encoded, err := encodeCollectionMetaVector(metas)
	if err != nil {
		return nil, err
	}
	return []iwire.Section{{ID: iwire.SectionCollectionMeta, Bytes: encoded}}, nil
}

func (s *Server) handleCreateIndex(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	if err := s.rejectClusterLocalMutation("create_index"); err != nil {
		return nil, err
	}
	s.metadataMu.Lock()
	defer s.metadataMu.Unlock()
	replay, remember, err := s.beginMetadataIdempotency(iwire.CommandCreateIndex, sections)
	if err != nil || replay != nil {
		return replay, err
	}
	if err := s.checkCatalogGuard(sections); err != nil {
		return nil, err
	}
	name, _, err := collectionRefFromSections(state, sections)
	if err != nil {
		return nil, err
	}
	raw, err := metadataSection(sections, iwire.SectionIndexDefinition)
	if err != nil {
		return nil, err
	}
	def, err := decodeIndexDefinition(raw)
	if err != nil {
		return nil, err
	}
	if err := normalizeClientIndexDefinition(def); err != nil {
		return nil, err
	}
	def.StoragePolicy = collections.RootStorageFast
	collection, err := s.collections.OpenCollection(name)
	if err != nil {
		return nil, metadataWrap(err)
	}
	for _, existing := range collection.Meta().Indexes {
		if existing.Name == def.Name {
			return nil, protocolError(iwire.ErrInvalidCommand, "duplicate index %q", def.Name)
		}
	}
	before, beforeOK := s.catalogMetadataFingerprint()
	meta, err := collection.CreateIndex(def)
	if err != nil {
		return nil, metadataWrap(err)
	}
	s.bumpCatalogVersionIfCatalogMetadataChanged(before, beforeOK)
	if s.documentService != nil {
		_ = s.documentService.InvalidatePreparedSearchCache(name)
	}
	if state != nil {
		state.cacheCollection(name, collection, s.maxCachedCollections)
	}
	encoded, err := encodeCollectionMeta(*meta)
	if err != nil {
		return nil, err
	}
	return remember([]iwire.Section{{ID: iwire.SectionCollectionMeta, Bytes: encoded}}), nil
}

func (s *Server) handleListIndexes(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	_, collection, err := s.openCollectionRef(state, sections)
	if err != nil {
		return nil, err
	}
	meta := collection.Meta()
	encoded, err := encodeIndexDefinitionVector(meta.Indexes)
	if err != nil {
		return nil, err
	}
	return []iwire.Section{{ID: iwire.SectionIndexDefinition, Bytes: encoded}}, nil
}

func (s *Server) handleDropIndex(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	if err := s.rejectClusterLocalMutation("drop_index"); err != nil {
		return nil, err
	}
	s.metadataMu.Lock()
	defer s.metadataMu.Unlock()
	replay, remember, err := s.beginMetadataIdempotency(iwire.CommandDropIndex, sections)
	if err != nil || replay != nil {
		return replay, err
	}
	if err := s.checkCatalogGuard(sections); err != nil {
		return nil, err
	}
	name, _, err := collectionRefFromSections(state, sections)
	if err != nil {
		return nil, err
	}
	raw, err := metadataSection(sections, iwire.SectionIndexName)
	if err != nil {
		return nil, err
	}
	indexName, err := decodeIndexName(raw)
	if err != nil {
		return nil, err
	}
	collection, err := s.collections.OpenCollection(name)
	if err != nil {
		return nil, metadataWrap(err)
	}
	before, beforeOK := s.catalogMetadataFingerprint()
	meta, err := collection.DropIndex(indexName)
	if err != nil {
		return nil, metadataWrap(err)
	}
	s.bumpCatalogVersionIfCatalogMetadataChanged(before, beforeOK)
	if s.documentService != nil {
		_ = s.documentService.InvalidatePreparedSearchCache(name)
	}
	if state != nil {
		state.cacheCollection(name, collection, s.maxCachedCollections)
	}
	encoded, err := encodeCollectionMeta(*meta)
	if err != nil {
		return nil, err
	}
	return remember([]iwire.Section{{ID: iwire.SectionCollectionMeta, Bytes: encoded}}), nil
}

func (s *Server) handleOpenCollection(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	name, err := collectionNameFromSections(sections)
	if err != nil {
		return nil, err
	}
	collection, err := s.collections.OpenCollection(name)
	if err != nil {
		return nil, metadataWrap(err)
	}
	state.syncDropEpoch(s)
	handle, err := state.addCollectionHandle(name, collection, s.maxCollectionHandles, s.maxCachedCollections)
	if err != nil {
		return nil, err
	}
	return []iwire.Section{{ID: iwire.SectionCollectionHandle, Bytes: encodeHandle(handle)}}, nil
}

func (s *Server) handleCloseCollection(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	handle, err := collectionHandleFromSections(state, sections)
	if err != nil {
		return nil, err
	}
	if !state.closeCollectionHandle(handle) {
		return nil, protocolError(iwire.ErrCollectionNotFound, "collection handle %d not found", handle)
	}
	return nil, nil
}

func (s *Server) handleCreateVectorIndex(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	if err := s.rejectClusterLocalMutation("create_vector_index"); err != nil {
		return nil, err
	}
	s.metadataMu.Lock()
	defer s.metadataMu.Unlock()
	if err := s.checkCatalogGuard(sections); err != nil {
		return nil, err
	}
	name, _, err := collectionRefFromSections(state, sections)
	if err != nil {
		return nil, err
	}
	raw, err := metadataSection(sections, iwire.SectionVectorIndexDefinition)
	if err != nil {
		return nil, err
	}
	def, err := decodeStandaloneVectorIndexDefinition(raw)
	if err != nil {
		return nil, err
	}
	collection, err := s.collections.OpenCollection(name)
	if err != nil {
		return nil, metadataWrap(err)
	}
	before, beforeOK := s.catalogMetadataFingerprint()
	meta, err := collection.CreateVectorIndex(def)
	if err != nil {
		return nil, metadataWrap(err)
	}
	s.bumpCatalogVersionIfCatalogMetadataChanged(before, beforeOK)
	if s.documentService != nil {
		_ = s.documentService.InvalidatePreparedSearchCache(name)
	}
	if state != nil {
		state.cacheCollection(name, collection, s.maxCachedCollections)
	}
	encoded, err := encodeCollectionMeta(*meta)
	if err != nil {
		return nil, err
	}
	return []iwire.Section{{ID: iwire.SectionCollectionMeta, Bytes: encoded}}, nil
}

func (s *Server) handleDropVectorIndex(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	if err := s.rejectClusterLocalMutation("drop_vector_index"); err != nil {
		return nil, err
	}
	s.metadataMu.Lock()
	defer s.metadataMu.Unlock()
	if err := s.checkCatalogGuard(sections); err != nil {
		return nil, err
	}
	name, _, err := collectionRefFromSections(state, sections)
	if err != nil {
		return nil, err
	}
	raw, err := metadataSection(sections, iwire.SectionIndexName)
	if err != nil {
		return nil, err
	}
	indexName, err := decodeIndexName(raw)
	if err != nil {
		return nil, err
	}
	collection, err := s.collections.OpenCollection(name)
	if err != nil {
		return nil, metadataWrap(err)
	}
	before, beforeOK := s.catalogMetadataFingerprint()
	meta, err := collection.DropVectorIndex(indexName)
	if err != nil {
		return nil, metadataWrap(err)
	}
	s.bumpCatalogVersionIfCatalogMetadataChanged(before, beforeOK)
	if s.documentService != nil {
		_ = s.documentService.InvalidatePreparedSearchCache(name)
	}
	if state != nil {
		state.cacheCollection(name, collection, s.maxCachedCollections)
	}
	encoded, err := encodeCollectionMeta(*meta)
	if err != nil {
		return nil, err
	}
	return []iwire.Section{{ID: iwire.SectionCollectionMeta, Bytes: encoded}}, nil
}

func (s *Server) handleCreateTextIndex(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	if err := s.rejectClusterLocalMutation("create_text_index"); err != nil {
		return nil, err
	}
	s.metadataMu.Lock()
	defer s.metadataMu.Unlock()
	if err := s.checkCatalogGuard(sections); err != nil {
		return nil, err
	}
	name, _, err := collectionRefFromSections(state, sections)
	if err != nil {
		return nil, err
	}
	raw, err := metadataSection(sections, iwire.SectionTextIndexDefinition)
	if err != nil {
		return nil, err
	}
	def, err := decodeStandaloneTextIndexDefinition(raw)
	if err != nil {
		return nil, err
	}
	collection, err := s.collections.OpenCollection(name)
	if err != nil {
		return nil, metadataWrap(err)
	}
	before, beforeOK := s.catalogMetadataFingerprint()
	meta, _, err := collection.CreateTextIndex(def)
	if err != nil {
		if s.bumpCatalogVersionIfCatalogMetadataChanged(before, beforeOK) && s.documentService != nil {
			_ = s.documentService.InvalidatePreparedSearchCache(name)
		}
		return nil, metadataWrap(err)
	}
	s.bumpCatalogVersionIfCatalogMetadataChanged(before, beforeOK)
	if s.documentService != nil {
		_ = s.documentService.InvalidatePreparedSearchCache(name)
	}
	if state != nil {
		state.cacheCollection(name, collection, s.maxCachedCollections)
	}
	encoded, err := encodeCollectionMeta(*meta)
	if err != nil {
		return nil, err
	}
	return []iwire.Section{{ID: iwire.SectionCollectionMeta, Bytes: encoded}}, nil
}

func (s *Server) handleDropTextIndex(state *connState, sections []iwire.Section) ([]iwire.Section, error) {
	if err := managerRequired(s.collections); err != nil {
		return nil, err
	}
	if err := s.rejectClusterLocalMutation("drop_text_index"); err != nil {
		return nil, err
	}
	s.metadataMu.Lock()
	defer s.metadataMu.Unlock()
	if err := s.checkCatalogGuard(sections); err != nil {
		return nil, err
	}
	name, _, err := collectionRefFromSections(state, sections)
	if err != nil {
		return nil, err
	}
	raw, err := metadataSection(sections, iwire.SectionIndexName)
	if err != nil {
		return nil, err
	}
	indexName, err := decodeIndexName(raw)
	if err != nil {
		return nil, err
	}
	collection, err := s.collections.OpenCollection(name)
	if err != nil {
		return nil, metadataWrap(err)
	}
	before, beforeOK := s.catalogMetadataFingerprint()
	meta, err := collection.DropTextIndex(indexName)
	if err != nil {
		if s.bumpCatalogVersionIfCatalogMetadataChanged(before, beforeOK) && s.documentService != nil {
			_ = s.documentService.InvalidatePreparedSearchCache(name)
		}
		return nil, metadataWrap(err)
	}
	s.bumpCatalogVersionIfCatalogMetadataChanged(before, beforeOK)
	if s.documentService != nil {
		_ = s.documentService.InvalidatePreparedSearchCache(name)
	}
	if state != nil {
		state.cacheCollection(name, collection, s.maxCachedCollections)
	}
	encoded, err := encodeCollectionMeta(*meta)
	if err != nil {
		return nil, err
	}
	return []iwire.Section{{ID: iwire.SectionCollectionMeta, Bytes: encoded}}, nil
}
