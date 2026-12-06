package raftentry

import "github.com/snissn/gomap/TreeDB/internal/nativewire"

type DecisionV1 string

const (
	DecisionAccepted DecisionV1 = "accepted"
	DecisionRejected DecisionV1 = "rejected"
)

type DuplicateModeV1 string

const (
	DuplicateReplayRequiredV1      DuplicateModeV1 = "replay-required"
	DuplicateFailClosedAllowedV1   DuplicateModeV1 = "duplicate-fail-closed-allowed"
	DuplicateRejectedUnsupportedV1 DuplicateModeV1 = "rejected"
)

type ResultReplayModeV1 string

const (
	ResultReplayPersistedPayloadOrDigestV1 ResultReplayModeV1 = "persisted-result-payload-or-digest"
	ResultReplayFailClosedV1               ResultReplayModeV1 = "fail-closed-until-result-store"
	ResultReplayNoneRejectedV1             ResultReplayModeV1 = "none-rejected"
)

type CommandRowV1 struct {
	Known                   bool
	CommandID               nativewire.CommandID
	NativeWireCommand       string
	CommandName             string
	Decision                DecisionV1
	DuplicateMode           DuplicateModeV1
	ResultReplayMode        ResultReplayModeV1
	CommandWALStatus        string
	CommandWALKind          string
	DeterministicEntryBytes string
	Reason                  string
}

func ClassifyNativeWireCommandV1(id nativewire.CommandID) CommandRowV1 {
	row, ok := commandRowsV1[id]
	if !ok {
		return CommandRowV1{CommandID: id}
	}
	return row
}

func AllCommandRowsV1() []CommandRowV1 {
	ids := []nativewire.CommandID{
		nativewire.CommandCreateCollection,
		nativewire.CommandListCollections,
		nativewire.CommandCreateIndex,
		nativewire.CommandListIndexes,
		nativewire.CommandDropIndex,
		nativewire.CommandCreateVectorIndex,
		nativewire.CommandDropVectorIndex,
		nativewire.CommandCreateTextIndex,
		nativewire.CommandDropTextIndex,
		nativewire.CommandOpenCollection,
		nativewire.CommandCloseCollection,
		nativewire.CommandDropCollection,
		nativewire.CommandDropCollectionsByPrefix,
		nativewire.CommandRenameCollection,
		nativewire.CommandInsertBatch,
		nativewire.CommandReplaceBatch,
		nativewire.CommandDeleteBatch,
		nativewire.CommandFlushCollection,
		nativewire.CommandFlushAll,
		nativewire.CommandCheckpoint,
		nativewire.CommandUpdateBSONSet,
		nativewire.CommandMutateDocuments,
		nativewire.CommandDeleteByFilter,
		nativewire.CommandFindAndModify,
		nativewire.CommandGetMany,
		nativewire.CommandIndexLookup,
		nativewire.CommandIndexRange,
		nativewire.CommandOpenScan,
		nativewire.CommandCursorNext,
		nativewire.CommandCursorClose,
		nativewire.CommandExplain,
		nativewire.CommandStats,
		nativewire.CommandVectorStatus,
		nativewire.CommandVectorSearchStrict,
		nativewire.CommandVectorSearchFast,
		nativewire.CommandVectorPinSearchSnapshot,
		nativewire.CommandVectorSearchPinned,
		nativewire.CommandVectorClosePinnedSnapshot,
		nativewire.CommandDenseVectorSearch,
		nativewire.CommandTypedDocumentUpsert,
		nativewire.CommandVectorInsert,
		nativewire.CommandVectorReplace,
		nativewire.CommandVectorDelete,
		nativewire.CommandTypedSourceReplace,
		nativewire.CommandTypedMetadataUpdate,
		nativewire.CommandSplitVectorInsertV1,
		nativewire.CommandVectorPrepareV1,
		nativewire.CommandCoveringIndexQuery,
		nativewire.CommandCountDocuments,
		nativewire.CommandDistinct,
		nativewire.CommandEndRetrySessions,
		nativewire.CommandBeginTxn,
		nativewire.CommandTxnGet,
		nativewire.CommandTxnPut,
		nativewire.CommandTxnDelete,
		nativewire.CommandTxnCommit,
		nativewire.CommandTxnAbort,
		nativewire.CommandWatchOpen,
		nativewire.CommandWatchNext,
		nativewire.CommandWatchClose,
	}
	rows := make([]CommandRowV1, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, ClassifyNativeWireCommandV1(id))
	}
	return rows
}

var commandRowsV1 = map[nativewire.CommandID]CommandRowV1{
	nativewire.CommandVectorPrepareV1:     acceptedRow(nativewire.CommandVectorPrepareV1, "CommandVectorPrepareV1", "vector_prepare_v1", "CollectionVectorPrepareV1", "bounded first partition", "separate source rebuild then command-owned staged packs/router and one live-binding completion root"),
	nativewire.CommandSplitVectorInsertV1: acceptedRow(nativewire.CommandSplitVectorInsertV1, "CommandSplitVectorInsertV1", "split_vector_insert_v1", "CollectionSplitVectorInsertV1", "fixed-peer split source insert", "bounded insert-only canonical row/intent and projection-only native graph/receipt, with durable completion"),
	nativewire.CommandCreateCollection: acceptedRow(
		nativewire.CommandCreateCollection,
		"CommandCreateCollection",
		"create_collection",
		"CatalogCreateCollection",
		"native-wire deterministic entry fixture",
		"first vertical-slice contract; duplicates fail closed until durable result replay lands",
	),

	nativewire.CommandCreateIndex:             rejectedRow(nativewire.CommandCreateIndex, "CommandCreateIndex", "create_index", "WAL-rejected", "future catalog index create", "future_rejected_v1", "index DDL is deterministic at native-wire level but has no accepted R3a command-WAL payload/recovery contract"),
	nativewire.CommandDropIndex:               rejectedRow(nativewire.CommandDropIndex, "CommandDropIndex", "drop_index", "WAL-rejected", "future catalog index drop", "future_rejected_v1", "index DDL is deterministic at native-wire level but has no accepted R3a command-WAL payload/recovery contract"),
	nativewire.CommandCreateVectorIndex:       rejectedRow(nativewire.CommandCreateVectorIndex, "CommandCreateVectorIndex", "create_vector_index", "WAL-rejected", "future catalog vector index create", "future_rejected_v1", "local-only vector index DDL has no accepted R3a command-WAL payload/recovery contract"),
	nativewire.CommandDropVectorIndex:         rejectedRow(nativewire.CommandDropVectorIndex, "CommandDropVectorIndex", "drop_vector_index", "WAL-rejected", "future catalog vector index drop", "future_rejected_v1", "local-only vector index DDL has no accepted R3a command-WAL payload/recovery contract"),
	nativewire.CommandCreateTextIndex:         rejectedRow(nativewire.CommandCreateTextIndex, "CommandCreateTextIndex", "create_text_index", "WAL-rejected", "future catalog text index create", "future_rejected_v1", "local-only text index DDL has no accepted R3a command-WAL payload/recovery contract"),
	nativewire.CommandDropTextIndex:           rejectedRow(nativewire.CommandDropTextIndex, "CommandDropTextIndex", "drop_text_index", "WAL-rejected", "future catalog text index drop", "future_rejected_v1", "local-only text index DDL has no accepted R3a command-WAL payload/recovery contract"),
	nativewire.CommandDropCollection:          rejectedRow(nativewire.CommandDropCollection, "CommandDropCollection", "drop_collection", "WAL-supported", "CatalogDropCollection", "local_only_mutation_v1", "local-only collection drop lowers to CatalogDropCollectionV1"),
	nativewire.CommandDropCollectionsByPrefix: rejectedRow(nativewire.CommandDropCollectionsByPrefix, "CommandDropCollectionsByPrefix", "drop_collections_by_prefix", "WAL-supported", "CatalogDropCollection", "local_only_mutation_v1", "local-only prefix collection drop lowers each drop to CatalogDropCollectionV1"),
	nativewire.CommandRenameCollection:        rejectedRow(nativewire.CommandRenameCollection, "CommandRenameCollection", "rename_collection", "WAL-supported", "CatalogRenameCollection", "local_only_mutation_v1", "local-only collection rename lowers to CatalogRenameCollectionV1"),

	nativewire.CommandInsertBatch:   acceptedRow(nativewire.CommandInsertBatch, "CommandInsertBatch", "insert_batch", "CollectionInsertBatchByID", "native-wire deterministic entry fixture", "accepted mutation widening slice; deterministic IDs/documents lower to collection command-WAL payload"),
	nativewire.CommandReplaceBatch:  acceptedRow(nativewire.CommandReplaceBatch, "CommandReplaceBatch", "replace_batch", "CollectionUpdateBatchByID", "native-wire deterministic entry fixture", "accepted mutation widening slice; existing-only replacements lower to collection update command-WAL payload"),
	nativewire.CommandDeleteBatch:   acceptedRow(nativewire.CommandDeleteBatch, "CommandDeleteBatch", "delete_batch", "CollectionDeleteBatchByID", "native-wire deterministic entry fixture", "accepted mutation widening slice; deterministic IDs lower to collection command-WAL payload"),
	nativewire.CommandUpdateBSONSet: acceptedRow(nativewire.CommandUpdateBSONSet, "CommandUpdateBSONSet", "update_bson_set", "CollectionUpdateBatchByID", "native-wire deterministic entry fixture", "accepted mutation widening slice; structured top-level BSON $set lowers to deterministic replacement command-WAL payload"),

	nativewire.CommandTypedDocumentUpsert: rejectedRow(nativewire.CommandTypedDocumentUpsert, "CommandTypedDocumentUpsert", "typed_document_upsert", "WAL-supported", "CollectionReplaceSourceByID (typed format 12)", "local_only_mutation_v1", "typed upsert has a local atomic command-WAL/replay contract but no replicated deterministic-entry contract"),
	nativewire.CommandVectorInsert:        rejectedRow(nativewire.CommandVectorInsert, "CommandVectorInsert", "vector_insert", "WAL-supported", "CollectionInsertBatchByID (via fixed-peer Raft owner)", "local_only_mutation_v1", "public vector insert is local-only routing; the owner lowers the validated request to the existing deterministic insert-batch Raft entry"),
	nativewire.CommandVectorReplace:       rejectedRow(nativewire.CommandVectorReplace, "CommandVectorReplace", "vector_replace", "WAL-supported", "CollectionUpdateBatchByID (via fixed-peer Raft owner)", "local_only_mutation_v1", "public colocated exact-ID replacement lowers to the existing scoped deterministic replace; original outcome is atomic SystemRoot metadata"),
	nativewire.CommandVectorDelete:        rejectedRow(nativewire.CommandVectorDelete, "CommandVectorDelete", "vector_delete", "WAL-supported", "CollectionDeleteBatchByID (via fixed-peer Raft owner)", "local_only_mutation_v1", "public colocated exact-ID deletion lowers to the existing scoped deterministic delete; original outcome is atomic SystemRoot metadata"),
	nativewire.CommandTypedSourceReplace:  rejectedRow(nativewire.CommandTypedSourceReplace, "CommandTypedSourceReplace", "typed_source_replace", "WAL-supported", "CollectionReplaceSourceByID (typed format 12 or delete-only format 10)", "local_only_mutation_v1", "typed source replacement has a local atomic command-WAL/replay contract but no replicated deterministic-entry contract"),
	nativewire.CommandTypedMetadataUpdate: rejectedRow(nativewire.CommandTypedMetadataUpdate, "CommandTypedMetadataUpdate", "typed_metadata_update", "WAL-supported", "CollectionUpdateBatchByID (typed metadata format 13)", "local_only_mutation_v1", "typed metadata update has a local partial command-WAL/replay contract but no replicated deterministic-entry contract"),
	nativewire.CommandMutateDocuments:     rejectedRow(nativewire.CommandMutateDocuments, "CommandMutateDocuments", "mutate_documents", "WAL-supported", "CollectionUpdateBatchByID", "local_only_mutation_v1", "local-only multi-format document mutation lowers to local collection update/insert command-WAL payloads"),
	nativewire.CommandDeleteByFilter:      rejectedRow(nativewire.CommandDeleteByFilter, "CommandDeleteByFilter", "delete_by_filter", "WAL-supported", "CollectionDeleteBatchByID", "local_only_mutation_v1", "local-only filter delete lowers to local collection delete command-WAL payloads"),
	nativewire.CommandFindAndModify:       rejectedRow(nativewire.CommandFindAndModify, "CommandFindAndModify", "find_and_modify", "WAL-supported", "CollectionUpdateBatchByID", "local_only_mutation_v1", "local-only atomic findAndModify lowers to local collection update/insert/delete command-WAL payloads"),

	nativewire.CommandFlushCollection: rejectedRow(nativewire.CommandFlushCollection, "CommandFlushCollection", "flush_collection", "WAL-supported", "local durability barrier", "local_only_barrier_v1", "local durability barriers are not replicated command identity"),
	nativewire.CommandFlushAll:        rejectedRow(nativewire.CommandFlushAll, "CommandFlushAll", "flush_all", "WAL-supported", "local durability barrier", "local_only_barrier_v1", "local durability barriers are not replicated command identity"),
	nativewire.CommandCheckpoint:      rejectedRow(nativewire.CommandCheckpoint, "CommandCheckpoint", "checkpoint", "WAL-supported", "local durability barrier", "local_only_barrier_v1", "local durability barriers are not replicated command identity"),

	nativewire.CommandListCollections:           rejectedRow(nativewire.CommandListCollections, "CommandListCollections", "list_collections", "read-only", "none", "read_rejected_v1", "reads and metadata listing are not replicated mutations"),
	nativewire.CommandListIndexes:               rejectedRow(nativewire.CommandListIndexes, "CommandListIndexes", "list_indexes", "read-only", "none", "read_rejected_v1", "reads and metadata listing are not replicated mutations"),
	nativewire.CommandOpenCollection:            rejectedRow(nativewire.CommandOpenCollection, "CommandOpenCollection", "open_collection", "read-only", "none", "read_rejected_v1", "connection-local collection handles are not deterministic command identity"),
	nativewire.CommandCloseCollection:           rejectedRow(nativewire.CommandCloseCollection, "CommandCloseCollection", "close_collection", "read-only", "none", "read_rejected_v1", "connection-local collection handles are not deterministic command identity"),
	nativewire.CommandGetMany:                   rejectedRow(nativewire.CommandGetMany, "CommandGetMany", "get_many", "read-only", "none", "read_rejected_v1", "reads are not replicated mutations"),
	nativewire.CommandIndexLookup:               rejectedRow(nativewire.CommandIndexLookup, "CommandIndexLookup", "index_lookup", "read-only", "none", "read_rejected_v1", "reads are not replicated mutations"),
	nativewire.CommandIndexRange:                rejectedRow(nativewire.CommandIndexRange, "CommandIndexRange", "index_range", "read-only", "none", "read_rejected_v1", "reads are not replicated mutations"),
	nativewire.CommandOpenScan:                  rejectedRow(nativewire.CommandOpenScan, "CommandOpenScan", "open_scan", "read-only", "none", "read_rejected_v1", "cursor state is not replicated command identity"),
	nativewire.CommandCursorNext:                rejectedRow(nativewire.CommandCursorNext, "CommandCursorNext", "cursor_next", "read-only", "none", "read_rejected_v1", "cursor state is not replicated command identity"),
	nativewire.CommandCursorClose:               rejectedRow(nativewire.CommandCursorClose, "CommandCursorClose", "cursor_close", "read-only", "none", "read_rejected_v1", "cursor state is not replicated command identity"),
	nativewire.CommandExplain:                   rejectedRow(nativewire.CommandExplain, "CommandExplain", "explain", "read-only", "none", "read_rejected_v1", "reads are not replicated mutations"),
	nativewire.CommandStats:                     rejectedRow(nativewire.CommandStats, "CommandStats", "stats", "read-only", "none", "read_rejected_v1", "reads are not replicated mutations"),
	nativewire.CommandVectorStatus:              rejectedRow(nativewire.CommandVectorStatus, "CommandVectorStatus", "vector_status", "read-only", "none", "read_rejected_v1", "vector status reads are not replicated mutations"),
	nativewire.CommandVectorSearchStrict:        rejectedRow(nativewire.CommandVectorSearchStrict, "CommandVectorSearchStrict", "vector_search_strict", "read-only", "none", "read_rejected_v1", "strict vector searches are not replicated mutations"),
	nativewire.CommandVectorSearchFast:          rejectedRow(nativewire.CommandVectorSearchFast, "CommandVectorSearchFast", "vector_search_fast", "read-only", "none", "read_rejected_v1", "fast vector searches are not replicated mutations"),
	nativewire.CommandVectorPinSearchSnapshot:   rejectedRow(nativewire.CommandVectorPinSearchSnapshot, "CommandVectorPinSearchSnapshot", "vector_pin_search_snapshot", "read-only", "none", "read_rejected_v1", "vector snapshot pins are connection-local read state"),
	nativewire.CommandVectorSearchPinned:        rejectedRow(nativewire.CommandVectorSearchPinned, "CommandVectorSearchPinned", "vector_search_pinned", "read-only", "none", "read_rejected_v1", "pinned vector searches are connection-local read state"),
	nativewire.CommandVectorClosePinnedSnapshot: rejectedRow(nativewire.CommandVectorClosePinnedSnapshot, "CommandVectorClosePinnedSnapshot", "vector_close_pinned_snapshot", "read-only", "none", "read_rejected_v1", "vector snapshot close is connection-local read state"),
	nativewire.CommandDenseVectorSearch:         rejectedRow(nativewire.CommandDenseVectorSearch, "CommandDenseVectorSearch", "dense_vector_search", "read-only", "none", "read_rejected_v1", "dense vector searches are not replicated mutations"),
	nativewire.CommandCoveringIndexQuery:        rejectedRow(nativewire.CommandCoveringIndexQuery, "CommandCoveringIndexQuery", "covering_index_query", "read-only", "none", "read_rejected_v1", "covering index queries are read-only"),
	nativewire.CommandCountDocuments:            rejectedRow(nativewire.CommandCountDocuments, "CommandCountDocuments", "count_documents", "read-only", "none", "read_rejected_v1", "count queries are read-only"),
	nativewire.CommandDistinct:                  rejectedRow(nativewire.CommandDistinct, "CommandDistinct", "distinct", "read-only", "none", "read_rejected_v1", "distinct queries are read-only"),
	nativewire.CommandEndRetrySessions:          rejectedRow(nativewire.CommandEndRetrySessions, "CommandEndRetrySessions", "end_retry_sessions", "read-only", "none", "read_rejected_v1", "in-memory retry cache eviction does not mutate durable storage"),
	nativewire.CommandBeginTxn:                  rejectedRow(nativewire.CommandBeginTxn, "CommandBeginTxn", "begin_txn", "read-only", "none", "read_rejected_v1", "connection-local transaction handle open does not mutate durable storage"),
	nativewire.CommandTxnGet:                    rejectedRow(nativewire.CommandTxnGet, "CommandTxnGet", "txn_get", "read-only", "none", "read_rejected_v1", "transactional point reads are not replicated mutations"),
	nativewire.CommandTxnPut:                    rejectedRow(nativewire.CommandTxnPut, "CommandTxnPut", "txn_put", "WAL-supported", "CollectionTxnBatch", "local_only_mutation_v1", "connection-local transaction staging lowers to CollectionTxnBatchV1 on commit"),
	nativewire.CommandTxnDelete:                 rejectedRow(nativewire.CommandTxnDelete, "CommandTxnDelete", "txn_delete", "WAL-supported", "CollectionTxnBatch", "local_only_mutation_v1", "connection-local transaction delete staging lowers to CollectionTxnBatchV1 on commit"),
	nativewire.CommandTxnCommit:                 rejectedRow(nativewire.CommandTxnCommit, "CommandTxnCommit", "txn_commit", "WAL-supported", "CollectionTxnBatch", "local_only_mutation_v1", "local-only multi-document transaction commit lowers to CollectionTxnBatchV1"),
	nativewire.CommandTxnAbort:                  rejectedRow(nativewire.CommandTxnAbort, "CommandTxnAbort", "txn_abort", "read-only", "none", "read_rejected_v1", "connection-local transaction abort does not mutate durable storage"),
	nativewire.CommandWatchOpen:                 rejectedRow(nativewire.CommandWatchOpen, "CommandWatchOpen", "watch_open", "read-only", "none", "read_rejected_v1", "change-stream watch open is connection-local read state"),
	nativewire.CommandWatchNext:                 rejectedRow(nativewire.CommandWatchNext, "CommandWatchNext", "watch_next", "read-only", "none", "read_rejected_v1", "change-stream watch polling is connection-local read state"),
	nativewire.CommandWatchClose:                rejectedRow(nativewire.CommandWatchClose, "CommandWatchClose", "watch_close", "read-only", "none", "read_rejected_v1", "change-stream watch close is connection-local read state"),
}

func acceptedRow(id nativewire.CommandID, nativeWireCommand, commandName, walKind, bytes, reason string) CommandRowV1 {
	return CommandRowV1{
		Known:                   true,
		CommandID:               id,
		NativeWireCommand:       nativeWireCommand,
		CommandName:             commandName,
		Decision:                DecisionAccepted,
		DuplicateMode:           DuplicateFailClosedAllowedV1,
		ResultReplayMode:        ResultReplayFailClosedV1,
		CommandWALStatus:        "WAL-supported",
		CommandWALKind:          walKind,
		DeterministicEntryBytes: bytes,
		Reason:                  reason,
	}
}

func rejectedRow(id nativewire.CommandID, nativeWireCommand, commandName, walStatus, walKind, bytes, reason string) CommandRowV1 {
	return CommandRowV1{
		Known:                   true,
		CommandID:               id,
		NativeWireCommand:       nativeWireCommand,
		CommandName:             commandName,
		Decision:                DecisionRejected,
		DuplicateMode:           DuplicateRejectedUnsupportedV1,
		ResultReplayMode:        ResultReplayNoneRejectedV1,
		CommandWALStatus:        walStatus,
		CommandWALKind:          walKind,
		DeterministicEntryBytes: bytes,
		Reason:                  reason,
	}
}
