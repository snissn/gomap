package mongogateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var (
	routedCRUDProcessNonce = initRoutedCRUDProcessNonce()
	routedCRUDTxnSeq       atomic.Uint64
)

func initRoutedCRUDProcessNonce() uint64 {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return binary.LittleEndian.Uint64(buf[:])
	}
	return uint64(time.Now().UnixNano())
}

func nextRoutedCRUDTxnID() string {
	return fmt.Sprintf("routed-crud:%x:%d", routedCRUDProcessNonce, routedCRUDTxnSeq.Add(1))
}

// clusterRoutedCRUDProvider returns the configured ClusterMultiShardTxnProvider
// when the server is backed by a multi-shard cluster submitter. Single-group
// mock submitters do not implement ClusterMultiShardTxnProvider and continue
// using their existing single-group paths untouched.
func (s *Server) clusterRoutedCRUDProvider() (ClusterMultiShardTxnProvider, bool) {
	if s == nil || !s.clusterSubmitterConfigured() {
		return nil, false
	}
	provider, ok := s.ClusterSubmitter.(ClusterMultiShardTxnProvider)
	return provider, ok
}

const maxRoutedRetryableWriteCacheEntries = 4096

type routedClusterCollectionResolver struct {
	ctx      context.Context
	provider ClusterMultiShardTxnProvider
	opener   clusterShardCollectionOpener
	db       string
}

func (r routedClusterCollectionResolver) OpenCollection(name string) (*collections.Collection, error) {
	targetDB := r.db
	targetCol := name
	if prefix := r.db + "."; strings.HasPrefix(name, prefix) {
		targetCol = strings.TrimPrefix(name, prefix)
	} else if dot := strings.IndexByte(name, '.'); dot > 0 {
		targetDB = name[:dot]
		targetCol = name[dot+1:]
	}
	colName, err := gatewayCollectionName(targetDB, targetCol)
	if err != nil {
		return nil, err
	}
	groupID, _, routeErr := r.provider.ResolveRouteGroup(r.ctx, targetDB, targetCol)
	if routeErr != nil {
		return nil, routeErr
	}
	if strings.TrimSpace(groupID) == "" {
		return nil, fmt.Errorf("collection %s.%s resolved to empty group id", targetDB, targetCol)
	}
	return r.opener.openRoutedShardCollection(r.ctx, groupID, colName)
}

type routedRetryableWriteKey struct {
	sessionUUID [16]byte
	txnNumber   int64
	hasStmtID   bool
	stmtID      int64
	commandName string
	db          string
	collection  string
}

type routedRetryableWriteEntry struct {
	fingerprint [32]byte
	done        chan struct{}
	inFlight    bool
	completed   bool
	attempt     uint64
	reply       wire.Document
}

type routedRetryableWriteCache struct {
	mu      sync.Mutex
	entries map[routedRetryableWriteKey]*routedRetryableWriteEntry
	order   []routedRetryableWriteKey
}

func (c *routedRetryableWriteCache) evictLocked() {
	if len(c.entries) <= maxRoutedRetryableWriteCacheEntries || len(c.order) == 0 {
		return
	}
	kept := c.order[:0]
	for _, k := range c.order {
		e, exists := c.entries[k]
		if !exists {
			continue
		}
		if len(c.entries) > maxRoutedRetryableWriteCacheEntries && !e.inFlight {
			delete(c.entries, k)
			continue
		}
		kept = append(kept, k)
	}
	c.order = kept
}

func (s *Server) routedRetryCache() *routedRetryableWriteCache {
	s.routedRetryOnce.Do(func() {
		s.routedRetryStore = &routedRetryableWriteCache{
			entries: make(map[routedRetryableWriteKey]*routedRetryableWriteEntry),
		}
	})
	return s.routedRetryStore
}

func computeRoutedRetryFingerprint(commandName, db, collection string, command wire.Document, sequences []wire.DocumentSequence) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte(commandName))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(db))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(collection))
	raw := bson.Raw(command)
	for _, field := range []string{"documents", "updates", "deletes", "ordered", "stmtId", "stmtIds"} {
		if val := raw.Lookup(field); !val.IsZero() {
			_, _ = h.Write([]byte{0})
			_, _ = h.Write([]byte(field))
			_, _ = h.Write([]byte{byte(val.Type)})
			_, _ = h.Write(val.Value)
		}
	}
	for _, seq := range sequences {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(seq.Identifier))
		for _, doc := range seq.Documents {
			_, _ = h.Write([]byte{0})
			_, _ = h.Write(doc)
		}
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

var errRoutedRetryMultiStmtUnsupported = errors.New("Mongo gateway routed retryable write supports at most one statement per command")

func parseRoutedRetryableWriteHeader(command wire.Document, commandName, db, collection string) (routedRetryableWriteKey, bool, error) {
	raw := bson.Raw(command)
	txnVal := raw.Lookup("txnNumber")
	if txnVal.IsZero() {
		return routedRetryableWriteKey{}, false, nil
	}
	txnNum, ok := strictBSONInt64(txnVal)
	if !ok || txnNum <= 0 {
		return routedRetryableWriteKey{}, false, fmt.Errorf("Mongo gateway %s txnNumber must be a positive integer", commandName)
	}
	lsidDoc, ok := raw.Lookup("lsid").DocumentOK()
	if !ok {
		return routedRetryableWriteKey{}, false, fmt.Errorf("Mongo gateway %s retryable write requires lsid", commandName)
	}
	_, data, ok := lsidDoc.Lookup("id").BinaryOK()
	if !ok || len(data) != 16 {
		return routedRetryableWriteKey{}, false, fmt.Errorf("Mongo gateway %s lsid.id must be a 16-byte binary UUID", commandName)
	}
	var (
		hasStmtID bool
		stmtID    int64
	)
	stmtVal := raw.Lookup("stmtId")
	stmtIDsVal := raw.Lookup("stmtIds")
	if !stmtVal.IsZero() && !stmtIDsVal.IsZero() {
		return routedRetryableWriteKey{}, false, fmt.Errorf("Mongo gateway %s cannot specify both stmtId and stmtIds", commandName)
	}
	if !stmtVal.IsZero() {
		id, ok := strictBSONInt64(stmtVal)
		if !ok {
			return routedRetryableWriteKey{}, false, fmt.Errorf("Mongo gateway %s stmtId must be an integer", commandName)
		}
		hasStmtID = true
		stmtID = id
	} else if !stmtIDsVal.IsZero() {
		arr, ok := stmtIDsVal.ArrayOK()
		if !ok {
			return routedRetryableWriteKey{}, false, fmt.Errorf("Mongo gateway %s stmtIds must be an array of integers", commandName)
		}
		vals, err := arr.Values()
		if err != nil || len(vals) == 0 {
			return routedRetryableWriteKey{}, false, fmt.Errorf("Mongo gateway %s stmtIds must be a non-empty array of integers", commandName)
		}
		if len(vals) > 1 {
			return routedRetryableWriteKey{}, false, errRoutedRetryMultiStmtUnsupported
		}
		id, ok := strictBSONInt64(vals[0])
		if !ok {
			return routedRetryableWriteKey{}, false, fmt.Errorf("Mongo gateway %s stmtIds elements must be integers", commandName)
		}
		hasStmtID = true
		stmtID = id
	}
	var uuid [16]byte
	copy(uuid[:], data)
	return routedRetryableWriteKey{
		sessionUUID: uuid,
		txnNumber:   txnNum,
		hasStmtID:   hasStmtID,
		stmtID:      stmtID,
		commandName: commandName,
		db:          db,
		collection:  collection,
	}, true, nil
}

func isRoutedRetryableReplyOK(reply wire.Document) bool {
	if len(reply) == 0 {
		return false
	}
	okVal := bson.Raw(reply).Lookup("ok")
	if f, ok := okVal.DoubleOK(); ok {
		return f == 1.0
	}
	if i, ok := okVal.Int32OK(); ok {
		return i == 1
	}
	if i, ok := okVal.Int64OK(); ok {
		return i == 1
	}
	return false
}

func isRoutedRetryableReplyAmbiguous(reply wire.Document, err error) bool {
	if errors.Is(err, collections.ErrCommitAmbiguous) {
		return true
	}
	if len(reply) == 0 {
		return false
	}
	raw := bson.Raw(reply)
	if labelsVal := raw.Lookup("errorLabels"); !labelsVal.IsZero() {
		if arr, ok := labelsVal.ArrayOK(); ok {
			if vals, vErr := arr.Values(); vErr == nil {
				for _, v := range vals {
					if s, ok := v.StringValueOK(); ok && s == "UnknownTransactionCommitResult" {
						return true
					}
				}
			}
		}
	}
	if code, ok := strictBSONInt64(raw.Lookup("code")); ok && int32(code) == commandCodeShutdownInProgress {
		return true
	}
	return false
}

func (s *Server) executeRoutedRetryableWrite(
	ctx context.Context,
	command wire.Document,
	sequences []wire.DocumentSequence,
	commandName, db, collection string,
	fn func(retryTxnID string) (wire.Document, error),
) (wire.Document, error) {
	key, hasRetry, err := parseRoutedRetryableWriteHeader(command, commandName, db, collection)
	if err != nil {
		if errors.Is(err, errRoutedRetryMultiStmtUnsupported) {
			return commandError(commandCodeCommandNotSupported, "CommandNotSupported", err.Error())
		}
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if !hasRetry {
		return fn("")
	}
	fp := computeRoutedRetryFingerprint(commandName, db, collection, command, sequences)
	cache := s.routedRetryCache()

	cache.mu.Lock()
	var entry *routedRetryableWriteEntry
	if existing, ok := cache.entries[key]; ok {
		if existing.completed {
			fpMatch := existing.fingerprint == fp
			replyCopy := wire.Document(append([]byte(nil), existing.reply...))
			cache.mu.Unlock()
			if !fpMatch {
				return commandError(commandCodeBadValue, "BadValue", "retryable write (lsid, txnNumber) payload mismatch")
			}
			return replyCopy, nil
		}
		if existing.inFlight {
			done := existing.done
			cache.mu.Unlock()
			select {
			case <-done:
			case <-ctx.Done():
				return readCommandError(ctx, ctx.Err())
			}
			cache.mu.Lock()
			if existing.completed {
				fpMatch := existing.fingerprint == fp
				replyCopy := wire.Document(append([]byte(nil), existing.reply...))
				cache.mu.Unlock()
				if !fpMatch {
					return commandError(commandCodeBadValue, "BadValue", "retryable write (lsid, txnNumber) payload mismatch")
				}
				return replyCopy, nil
			}
			cache.mu.Unlock()
			return commandError(mongoTxnCodeWriteConflict, "WriteConflict", "WriteConflict error: concurrent retryable write in progress")
		}
		if existing.fingerprint != fp {
			cache.mu.Unlock()
			return commandError(commandCodeBadValue, "BadValue", "retryable write (lsid, txnNumber) payload mismatch")
		}
		existing.inFlight = true
		existing.done = make(chan struct{})
		entry = existing
	} else {
		entry = &routedRetryableWriteEntry{
			fingerprint: fp,
			done:        make(chan struct{}),
			inFlight:    true,
		}
		cache.entries[key] = entry
		cache.order = append(cache.order, key)
		cache.evictLocked()
	}
	attempt := entry.attempt
	cache.mu.Unlock()

	detTxnID := fmt.Sprintf("routed-retry:%x:%d:%t:%d:%x:a%d", key.sessionUUID, key.txnNumber, key.hasStmtID, key.stmtID, fp[:8], attempt)
	reply, execErr := fn(detTxnID)

	cache.mu.Lock()
	entry.inFlight = false
	if execErr == nil && isRoutedRetryableReplyOK(reply) {
		entry.completed = true
		entry.reply = wire.Document(append([]byte(nil), reply...))
	} else if !isRoutedRetryableReplyAmbiguous(reply, execErr) {
		// Definitive non-ambiguous failure (e.g. prepare abort / WriteConflict):
		// advance attempt so the next retry allocates a fresh 2PC txnID instead
		// of hitting ErrTwoPCAlreadyAborted. Ambiguous commits keep the same
		// attempt so replay deduplicates via 2PC recovery.
		entry.attempt++
	}
	cache.evictLocked()
	close(entry.done)
	cache.mu.Unlock()

	return reply, execErr
}

// validateRoutedClusterWriteCommand validates writeConcern and rejects stray
// transaction markers on the routed CRUD path while allowing valid
// non-transactional retryable writes (lsid + positive txnNumber).
func validateRoutedClusterWriteCommand(command wire.Document, commandName string) (wire.Document, bool, error) {
	raw := bson.Raw(command)
	if !raw.Lookup("startTransaction").IsZero() || !raw.Lookup("autocommit").IsZero() {
		doc, cmdErr := commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway %s does not support stray transaction markers on non-transactional writes", commandName))
		return doc, true, cmdErr
	}
	if value := raw.Lookup("writeConcern"); !value.IsZero() {
		writeConcern, ok := value.DocumentOK()
		if !ok {
			doc, cmdErr := commandError(commandCodeBadValue, "BadValue", "Mongo command field \"writeConcern\" must be a document")
			return doc, true, cmdErr
		}
		elements, err := writeConcern.Elements()
		if err != nil {
			doc, cmdErr := commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo command field \"writeConcern\" is malformed: %v", err))
			return doc, true, cmdErr
		}
		seenW := false
		for _, elem := range elements {
			key, err := elem.KeyErr()
			if err != nil {
				doc, cmdErr := commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo command field \"writeConcern\" is malformed: %v", err))
				return doc, true, cmdErr
			}
			switch key {
			case "w":
				if seenW {
					doc, cmdErr := commandError(commandCodeBadValue, "BadValue", "Mongo writeConcern field \"w\" is duplicated")
					return doc, true, cmdErr
				}
				seenW = true
				if _, err := parseClusterWriteConcernW(elem.Value()); err != nil {
					doc, cmdErr := commandError(commandCodeBadValue, "BadValue", err.Error())
					return doc, true, cmdErr
				}
			default:
				doc, cmdErr := commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway cluster writeConcern does not support %q", key))
				return doc, true, cmdErr
			}
		}
	}
	return nil, false, nil
}

func resolveRoutedCRUDGroup(ctx context.Context, provider ClusterMultiShardTxnProvider, db, collection string) (string, uint64, wire.Document, error) {
	groupID, term, routeErr := provider.ResolveRouteGroup(ctx, db, collection)
	if routeErr != nil {
		doc, err := mongoClusterMutationCommandError(routeErr)
		return "", 0, doc, err
	}
	if strings.TrimSpace(groupID) == "" {
		doc, err := commandError(
			commandCodeNotWritablePrimary,
			"NotWritablePrimary",
			fmt.Sprintf("collection %s.%s resolved to empty group id", db, collection),
		)
		return "", 0, doc, err
	}
	return groupID, term, nil, nil
}

func mapRoutedCRUDCommitError(res multiShard2PCResult) (wire.Document, error) {
	if res.err == nil {
		return marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
	}
	if res.ambiguous {
		return mongoCommitAmbiguousCommandError(res.err)
	}
	if errors.Is(res.err, collections.ErrTxnConflict) {
		return commandError(mongoTxnCodeWriteConflict, "WriteConflict", "WriteConflict error: this operation conflicted with another operation")
	}
	if collections.IsDuplicateKeyError(res.err) {
		return commandError(commandCodeDuplicateKey, "DuplicateKey", res.err.Error())
	}
	return mongoClusterMutationCommandError(res.err)
}

func commitRoutedCRUDWrites(ctx context.Context, provider ClusterMultiShardTxnProvider, groupID string, term uint64, writes []ClusterTxnWrite) multiShard2PCResult {
	return commitRoutedCRUDWritesWithTxnID(ctx, provider, groupID, term, "", writes)
}

func commitRoutedCRUDWritesWithTxnID(ctx context.Context, provider ClusterMultiShardTxnProvider, groupID string, term uint64, txnID string, writes []ClusterTxnWrite) multiShard2PCResult {
	if len(writes) == 0 {
		return multiShard2PCResult{}
	}
	if txnID == "" {
		txnID = nextRoutedCRUDTxnID()
	}
	staged := make([]stagedMultiShardWrite, len(writes))
	for i, w := range writes {
		staged[i] = stagedMultiShardWrite{
			groupID: groupID,
			term:    term,
			write:   w,
		}
	}
	return executeMultiShard2PC(ctx, provider, txnID, staged)
}

func checkRoutedCRUDPrepareLocks(provider ClusterMultiShardTxnProvider, groupID, colName string, docIDs [][]byte) error {
	if len(docIDs) == 0 {
		return nil
	}
	checker, ok := provider.(clusterShardPrepareLockChecker)
	if !ok {
		return nil
	}
	return checker.checkRoutedShardPrepareLocks(groupID, colName, docIDs)
}

func (s *Server) clusterRoutedFindResponse(ctx context.Context, provider ClusterMultiShardTxnProvider, command wire.Document, cursorOwner int64) (wire.Document, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel, err := applyCommandMaxTimeMS(ctx, command)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	defer cancel()

	collection, err := commandString(command, "find")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	filter, err := commandOptionalDocument(command, "filter")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	plan, err := parseFindPlan(command, filter)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	batchSize, batchSizeSet, err := optionalInt32FieldWithPresence(command, "batchSize")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	singleBatch, err := optionalBoolField(command, "singleBatch")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if ctx.Err() != nil {
		return readCommandError(ctx, ctx.Err())
	}

	groupID, _, errDoc, err := resolveRoutedCRUDGroup(ctx, provider, db, collection)
	if err != nil || errDoc != nil {
		return errDoc, err
	}

	var matched []wire.Document
	if opener, ok := provider.(clusterShardCollectionOpener); ok {
		col, err := opener.openRoutedShardCollection(ctx, groupID, colName)
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if plan.hint.present {
				return commandError(commandCodeBadValue, "BadValue", "Mongo gateway find hint does not name an existing index")
			}
			return marshalCursorResponse(db, collection, bson.A{})
		}
		if err != nil {
			return mongoClusterMutationCommandError(err)
		}
		result, err := s.executeFindContext(ctx, col, plan)
		if err != nil {
			return readCommandError(ctx, err)
		}
		if ctx.Err() != nil {
			return readCommandError(ctx, ctx.Err())
		}
		matched = result.docs
	} else if exactID, ok := planExactIDKey(plan); ok {
		doc, found, err := provider.GetShardDocument(ctx, groupID, colName, exactID)
		if err != nil {
			return mongoClusterMutationCommandError(err)
		}
		if ctx.Err() != nil {
			return readCommandError(ctx, ctx.Err())
		}
		if found {
			cloned := wire.Document(append([]byte(nil), doc...))
			ok, err := documentMatchesPlan(cloned, plan)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			if ok {
				matched = []wire.Document{cloned}
			}
		}
		if plan.skip > 0 {
			if int(plan.skip) >= len(matched) {
				matched = nil
			} else {
				matched = matched[plan.skip:]
			}
		}
		if plan.limit > 0 && int(plan.limit) < len(matched) {
			matched = matched[:plan.limit]
		}
	} else {
		qp, ok := provider.(ClusterMultiShardQueryProvider)
		if !ok {
			return commandError(commandCodeBadValue, "BadValue", "routed find with non-_id filter requires ClusterMultiShardQueryProvider")
		}
		rows, err := scanMultiShardTxnCollection(ctx, qp, nil, nil, groupID, colName, s.maxFindScanDocuments())
		if err != nil {
			return mongoClusterMutationCommandError(err)
		}
		if ctx.Err() != nil {
			return readCommandError(ctx, ctx.Err())
		}
		matched = make([]wire.Document, 0, len(rows))
		for _, row := range rows {
			ok, err := documentMatchesPlan(row.doc, plan)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			if ok {
				matched = append(matched, row.doc)
			}
		}
		if plan.sort.field != "" || len(plan.sort.terms) > 0 {
			if err := validateFindSortDocuments(matched, plan.sort); err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			sort.SliceStable(matched, func(i, j int) bool {
				return compareDocumentsForFindSort(matched[i], matched[j], plan.sort) < 0
			})
		}
		if plan.skip > 0 {
			if int(plan.skip) >= len(matched) {
				matched = nil
			} else {
				matched = matched[plan.skip:]
			}
		}
		if plan.limit > 0 && int(plan.limit) < len(matched) {
			matched = matched[:plan.limit]
		}
	}

	ns := db + "." + collection
	if singleBatch {
		normalizedBatchSize, err := normalizeBatchSize(int(batchSize), batchSizeSet, defaultCursorBatchSize)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		firstBatch, _, err := documentsBatchWithLimit(matched, plan.projection, normalizedBatchSize, s.maxFindBatchBytes())
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		return marshalCursorResponseWithID(ns, 0, "firstBatch", firstBatch)
	}
	cursorID, firstBatch, err := s.openCursor(ns, matched, plan.projection, int(batchSize), batchSizeSet, defaultCursorBatchSize, cursorOwner)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	return marshalCursorResponseWithID(ns, cursorID, "firstBatch", firstBatch)
}

func (s *Server) clusterRoutedCountResponse(ctx context.Context, provider ClusterMultiShardTxnProvider, command wire.Document) (wire.Document, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if doc, rejected, err := rejectTransactionalCommand(command, "count"); rejected {
		return doc, err
	}
	collection, err := commandString(command, "count")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	filter, err := commandOptionalDocument(command, "query")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	predicates, orBranches, norBranches, err := parseFindFilter(filter)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	skip, limit, err := parseFindPagination(command)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if ctx.Err() != nil {
		return readCommandError(ctx, ctx.Err())
	}

	groupID, _, errDoc, err := resolveRoutedCRUDGroup(ctx, provider, db, collection)
	if err != nil || errDoc != nil {
		return errDoc, err
	}

	plan := finalizeFindPlan(findPlan{
		predicates:  predicates,
		orBranches:  orBranches,
		norBranches: norBranches,
		skip:        skip,
		limit:       limit,
	})

	if opener, ok := provider.(clusterShardCollectionOpener); ok {
		col, err := opener.openRoutedShardCollection(ctx, groupID, colName)
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return marshalDocument(bson.D{{Key: "n", Value: int64(0)}, {Key: "ok", Value: 1.0}})
		}
		if err != nil {
			return mongoClusterMutationCommandError(err)
		}
		if n, handled, err := tryCoveringCount(ctx, col, predicates, orBranches, norBranches, int(skip), int(limit), s.maxFindScanDocuments()); err != nil {
			return readCommandError(ctx, err)
		} else if handled {
			return marshalDocument(bson.D{{Key: "n", Value: n}, {Key: "ok", Value: 1.0}})
		}
		result, err := s.executeFindContext(ctx, col, plan)
		if err != nil {
			return readCommandError(ctx, err)
		}
		if ctx.Err() != nil {
			return readCommandError(ctx, ctx.Err())
		}
		return marshalDocument(bson.D{{Key: "n", Value: int64(len(result.docs))}, {Key: "ok", Value: 1.0}})
	}
	var rows []multiShardOverlayDoc
	if exactID, ok := planExactIDKey(plan); ok {
		doc, found, err := provider.GetShardDocument(ctx, groupID, colName, exactID)
		if err != nil {
			return mongoClusterMutationCommandError(err)
		}
		if found {
			cloned := append([]byte(nil), doc...)
			rows = []multiShardOverlayDoc{{
				id:        exactID,
				doc:       cloned,
				baseFound: true,
				baseDoc:   cloned,
			}}
		}
	} else {
		qp, ok := provider.(ClusterMultiShardQueryProvider)
		if !ok {
			return commandError(commandCodeBadValue, "BadValue", "routed count with non-_id filter requires ClusterMultiShardQueryProvider")
		}
		rows, err = scanMultiShardTxnCollection(ctx, qp, nil, nil, groupID, colName, s.maxFindScanDocuments())
		if err != nil {
			return mongoClusterMutationCommandError(err)
		}
	}
	if ctx.Err() != nil {
		return readCommandError(ctx, ctx.Err())
	}

	var matched int64
	for _, row := range rows {
		ok, err := documentMatchesPlan(row.doc, plan)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		if ok {
			matched++
		}
	}
	if plan.skip > 0 {
		if int64(plan.skip) >= matched {
			matched = 0
		} else {
			matched -= int64(plan.skip)
		}
	}
	if plan.limit > 0 && int64(plan.limit) < matched {
		matched = int64(plan.limit)
	}
	return marshalDocument(bson.D{
		{Key: "n", Value: matched},
		{Key: "ok", Value: 1.0},
	})
}

func (s *Server) clusterRoutedAggregateResponse(ctx context.Context, provider ClusterMultiShardTxnProvider, command wire.Document, pipeline []wire.Document, cursorOwner int64) (wire.Document, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if doc, rejected, err := rejectTransactionalCommand(command, "aggregate"); rejected {
		return doc, err
	}
	collection, err := commandString(command, "aggregate")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	cursorDoc, err := requiredDocumentField(command, "cursor")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if err := validateAggregateCursor(cursorDoc); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	batchSize, batchSizeSet, err := optionalInt32FieldWithPresence(cursorDoc, "batchSize")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if _, err := normalizeBatchSize(int(batchSize), batchSizeSet, defaultCursorBatchSize); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if ctx.Err() != nil {
		return readCommandError(ctx, ctx.Err())
	}

	groupID, _, errDoc, err := resolveRoutedCRUDGroup(ctx, provider, db, collection)
	if err != nil || errDoc != nil {
		return errDoc, err
	}

	opener, hasOpener := provider.(clusterShardCollectionOpener)
	if !hasOpener {
		for _, stage := range pipeline {
			if !bson.Raw(stage).Lookup("$lookup").IsZero() {
				return commandError(commandCodeCommandNotSupported, "CommandNotSupported", "Mongo gateway routed multi-shard aggregate does not support $lookup")
			}
		}
	}

	if aggregatePipelineNeedsQueryIR(pipeline) {
		if hasOpener {
			compiled, err := s.compileMongoAggregatePipeline(db, collection, colName, pipeline, cursorOwner)
			if err != nil {
				if errors.Is(err, errAggregateUnauthorized) {
					return commandError(13, "Unauthorized", err.Error())
				}
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			col, err := opener.openRoutedShardCollection(ctx, groupID, colName)
			if errors.Is(err, collections.ErrCollectionNotFound) {
				return marshalCursorResponse(db, collection, bson.A{})
			}
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
			resolver := routedClusterCollectionResolver{
				ctx:      ctx,
				provider: provider,
				opener:   opener,
				db:       db,
			}
			docs, _, _, err := s.executeCompiledMongoAggregateWithResolver(ctx, col, db, compiled, resolver)
			if err != nil {
				return readCommandError(ctx, err)
			}
			if ctx.Err() != nil {
				return readCommandError(ctx, ctx.Err())
			}
			ns := db + "." + collection
			cursorID, firstBatch, err := s.openCursor(ns, docs, compiledProjection{}, int(batchSize), batchSizeSet, defaultCursorBatchSize, cursorOwner)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			return marshalCursorResponseWithID(ns, cursorID, "firstBatch", firstBatch)
		}
	}

	stages, err := parseAggregateStages(pipeline)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}

	if opener, ok := provider.(clusterShardCollectionOpener); ok {
		col, err := opener.openRoutedShardCollection(ctx, groupID, colName)
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return marshalCursorResponse(db, collection, bson.A{})
		}
		if err != nil {
			return mongoClusterMutationCommandError(err)
		}
		plan := findPlan{}
		consumed := 0
		if len(stages) > 0 && stages[0].name == "$match" {
			plan = stages[0].plan
			consumed++
		}
		if len(stages) > consumed && stages[consumed].name == "$sort" {
			plan.sort = stages[consumed].plan.sort
			consumed++
		}
		if len(stages) > consumed && stages[consumed].name == "$skip" && stages[consumed].amount <= math.MaxInt32 {
			plan.skip = int32(stages[consumed].amount)
			consumed++
		}
		if len(stages) > consumed && stages[consumed].name == "$limit" && stages[consumed].amount <= math.MaxInt32 {
			plan.limit = int32(stages[consumed].amount)
			consumed++
		}
		plan = finalizeFindPlan(plan)
		remStages := stages[consumed:]
		if len(remStages) == 1 && (remStages[0].name == "$count" || remStages[0].name == "$group") && plan.sort.field == "" && len(plan.sort.terms) == 0 {
			if n, handled, err := tryCoveringCount(ctx, col, plan.predicates, plan.orBranches, plan.norBranches, int(plan.skip), int(plan.limit), s.maxFindScanDocuments()); err != nil {
				return readCommandError(ctx, err)
			} else if handled {
				var countDocs []wire.Document
				if n > 0 {
					var row bson.D
					if remStages[0].name == "$group" {
						row = bson.D{{Key: "_id", Value: int32(1)}, {Key: remStages[0].countField, Value: n}}
					} else {
						row = bson.D{{Key: remStages[0].countField, Value: n}}
					}
					docBytes, marshalErr := marshalDocument(row)
					if marshalErr != nil {
						return commandError(commandCodeBadValue, "BadValue", marshalErr.Error())
					}
					countDocs = []wire.Document{docBytes}
				}
				ns := db + "." + collection
				cursorID, firstBatch, cursorErr := s.openCursor(ns, countDocs, compiledProjection{}, int(batchSize), batchSizeSet, defaultCursorBatchSize, cursorOwner)
				if cursorErr != nil {
					return commandError(commandCodeBadValue, "BadValue", cursorErr.Error())
				}
				return marshalCursorResponseWithID(ns, cursorID, "firstBatch", firstBatch)
			}
		}
		result, err := s.executeFindContext(ctx, col, plan)
		if err != nil {
			return readCommandError(ctx, err)
		}
		if ctx.Err() != nil {
			return readCommandError(ctx, ctx.Err())
		}
		resultDocs, err := executeAggregateStages(ctx, result.docs, remStages)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		if ctx.Err() != nil {
			return readCommandError(ctx, ctx.Err())
		}
		ns := db + "." + collection
		cursorID, firstBatch, err := s.openCursor(ns, resultDocs, compiledProjection{}, int(batchSize), batchSizeSet, defaultCursorBatchSize, cursorOwner)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		return marshalCursorResponseWithID(ns, cursorID, "firstBatch", firstBatch)
	}

	var rows []multiShardOverlayDoc
	exactHandled := false
	if len(stages) > 0 && stages[0].name == "$match" {
		if exactID, ok := planExactIDKey(stages[0].plan); ok {
			doc, found, err := provider.GetShardDocument(ctx, groupID, colName, exactID)
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
			if found {
				cloned := append([]byte(nil), doc...)
				rows = []multiShardOverlayDoc{{
					id:        exactID,
					doc:       cloned,
					baseFound: true,
					baseDoc:   cloned,
				}}
			}
			exactHandled = true
		}
	}
	if !exactHandled {
		qp, ok := provider.(ClusterMultiShardQueryProvider)
		if !ok {
			return commandError(commandCodeBadValue, "BadValue", "routed aggregate requires ClusterMultiShardQueryProvider")
		}
		rows, err = scanMultiShardTxnCollection(ctx, qp, nil, nil, groupID, colName, s.maxFindScanDocuments())
		if err != nil {
			return mongoClusterMutationCommandError(err)
		}
	}
	if ctx.Err() != nil {
		return readCommandError(ctx, ctx.Err())
	}

	docs := make([]wire.Document, len(rows))
	for i := range rows {
		docs[i] = rows[i].doc
	}
	resultDocs, err := executeAggregateStages(ctx, docs, stages)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if ctx.Err() != nil {
		return readCommandError(ctx, ctx.Err())
	}

	ns := db + "." + collection
	cursorID, firstBatch, err := s.openCursor(ns, resultDocs, compiledProjection{}, int(batchSize), batchSizeSet, defaultCursorBatchSize, cursorOwner)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	return marshalCursorResponseWithID(ns, cursorID, "firstBatch", firstBatch)
}

func (s *Server) clusterRoutedInsertResponse(ctx context.Context, provider ClusterMultiShardTxnProvider, command wire.Document, sequences []wire.DocumentSequence) (wire.Document, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if doc, rejected, err := validateRoutedClusterWriteCommand(command, "insert"); rejected {
		return doc, err
	}
	collection, err := commandString(command, "insert")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	return s.executeRoutedRetryableWrite(ctx, command, sequences, "insert", db, collection, func(retryTxnID string) (wire.Document, error) {
		return s.executeClusterRoutedInsert(ctx, provider, command, sequences, db, collection, retryTxnID)
	})
}

func (s *Server) executeClusterRoutedInsert(ctx context.Context, provider ClusterMultiShardTxnProvider, command wire.Document, sequences []wire.DocumentSequence, db, collection, retryTxnID string) (wire.Document, error) {
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	docs, err := commandDocuments(command, sequences, "documents")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	ordered, _, err := mongoCommandOrdered(command)
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if retryTxnID != "" && len(docs) > 1 {
		return commandError(commandCodeCommandNotSupported, "CommandNotSupported", errRoutedRetryMultiStmtUnsupported.Error())
	}
	if len(docs) > defaultMaxWriteBatchSize {
		return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway insert exceeds maxWriteBatchSize %d", defaultMaxWriteBatchSize))
	}

	groupID, term, errDoc, err := resolveRoutedCRUDGroup(ctx, provider, db, collection)
	if err != nil || errDoc != nil {
		return errDoc, err
	}

	type preparedRoutedInsert struct {
		id      []byte
		payload []byte
	}
	prepared := make([]preparedRoutedInsert, len(docs))
	for i, doc := range docs {
		id, payload, err := prepareInsertDocument(doc, collections.DocumentFormatBSON)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		prepared[i] = preparedRoutedInsert{id: id, payload: payload}
	}

	var inserted int32
	var writeErrors []mongoWriteError

	for i, prep := range prepared {
		_, found, getErr := provider.GetShardDocument(ctx, groupID, colName, prep.id)
		if getErr != nil {
			return mongoClusterMutationCommandError(getErr)
		}
		if found {
			dupErr := fmt.Errorf("%w: E11000 duplicate key error collection: %s", collections.ErrDocumentExists, colName)
			writeErrors = append(writeErrors, mongoWriteError{index: i, err: dupErr})
			if ordered {
				break
			}
			continue
		}

		res := commitRoutedCRUDWritesWithTxnID(ctx, provider, groupID, term, retryTxnID, []ClusterTxnWrite{{
			Collection:           colName,
			DocumentID:           prep.id,
			Document:             prep.payload,
			Op:                   ClusterTxnWriteInsert,
			HasExpectedPrev:      true,
			ExpectedPrevFound:    false,
			ExpectedPrevDocument: nil,
		}})
		if res.err != nil {
			if collections.IsDuplicateKeyError(res.err) {
				writeErrors = append(writeErrors, mongoWriteError{index: i, err: res.err})
				if ordered {
					break
				}
				continue
			}
			return mapRoutedCRUDCommitError(res)
		}
		inserted++
	}

	return marshalInsertResponseWithWriteErrors(inserted, writeErrors)
}

func (s *Server) clusterRoutedUpdateResponse(ctx context.Context, provider ClusterMultiShardTxnProvider, command wire.Document, sequences []wire.DocumentSequence) (wire.Document, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if doc, rejected, err := validateRoutedClusterWriteCommand(command, "update"); rejected {
		return doc, err
	}
	collection, err := commandString(command, "update")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	return s.executeRoutedRetryableWrite(ctx, command, sequences, "update", db, collection, func(retryTxnID string) (wire.Document, error) {
		return s.executeClusterRoutedUpdate(ctx, provider, command, sequences, db, collection, retryTxnID)
	})
}

func (s *Server) executeClusterRoutedUpdate(ctx context.Context, provider ClusterMultiShardTxnProvider, command wire.Document, sequences []wire.DocumentSequence, db, collection, retryTxnID string) (wire.Document, error) {
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	updates, err := commandDocuments(command, sequences, "updates")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	ordered, _, err := mongoCommandOrdered(command)
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if retryTxnID != "" && len(updates) > 1 {
		return commandError(commandCodeCommandNotSupported, "CommandNotSupported", errRoutedRetryMultiStmtUnsupported.Error())
	}
	if len(updates) > defaultMaxWriteBatchSize {
		return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway update exceeds maxWriteBatchSize %d", defaultMaxWriteBatchSize))
	}

	groupID, term, errDoc, err := resolveRoutedCRUDGroup(ctx, provider, db, collection)
	if err != nil || errDoc != nil {
		return errDoc, err
	}

	parsed := make([]mongoUpdateItem, len(updates))
	for i, upd := range updates {
		item, err := parseMongoUpdateItem(i, upd)
		if err != nil {
			return mongoUpdateParseCommandError(err)
		}
		parsed[i] = item
	}

	var matchedTotal, modifiedTotal int32
	var upserted []mongoUpdateUpserted
	var writeErrors []mongoWriteError

	for i, item := range parsed {

		var (
			idBytes           []byte
			usePointRead      bool
			needsFilterVerify bool
		)
		if item.exactID {
			idBytes = item.key
			usePointRead = true
		} else if exactKey, ok := planExactIDKey(item.plan); ok {
			idBytes = exactKey
			usePointRead = true
			needsFilterVerify = true
		}

		var (
			itemWrites   []ClusterTxnWrite
			itemMatched  int32
			itemModified int32
			itemUpserted []mongoUpdateUpserted
		)

		if usePointRead {
			if lockErr := checkRoutedCRUDPrepareLocks(provider, groupID, colName, [][]byte{idBytes}); lockErr != nil {
				return mapRoutedCRUDCommitError(multiShard2PCResult{err: lockErr})
			}
			item.key = idBytes
			existing, found, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, nil, nil, groupID, colName, idBytes)
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
			if found && needsFilterVerify {
				match, err := documentMatchesPlan(existing, item.plan)
				if err != nil {
					writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
					if ordered {
						break
					}
					continue
				}
				if match && len(item.elemMatchPreds) > 0 {
					match, err = documentMatchesPositionalElemMatch(existing, item.elemMatchPreds)
					if err != nil {
						writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
						if ordered {
							break
						}
						continue
					}
				}
				if !match {
					found = false
				}
			}
			if !found {
				if !item.upsert {
					continue
				}
				upsertDoc, err := mongoUpsertDocument(item)
				if err != nil {
					writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
					if ordered {
						break
					}
					continue
				}
				id, payload, err := prepareInsertDocument(upsertDoc, collections.DocumentFormatBSON)
				if err != nil {
					writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
					if ordered {
						break
					}
					continue
				}
				itemWrites = append(itemWrites, ClusterTxnWrite{
					Collection:           colName,
					DocumentID:           id,
					Document:             payload,
					Op:                   ClusterTxnWritePut,
					HasExpectedPrev:      true,
					ExpectedPrevFound:    baseFound,
					ExpectedPrevDocument: baseDoc,
				})
				itemMatched++
				itemUpserted = append(itemUpserted, mongoUpdateUpserted{
					index: i,
					id:    bson.Raw(upsertDoc).Lookup("_id"),
				})
			} else {
				replacement, changed, err := applyMongoUpdateToBSONDocument(item, existing)
				if err != nil {
					writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
					if ordered {
						break
					}
					continue
				}
				itemMatched++
				if changed {
					op := ClusterTxnWriteUpdate
					if len(item.mutation.replace) > 0 {
						op = ClusterTxnWritePut
					}
					itemWrites = append(itemWrites, ClusterTxnWrite{
						Collection:           colName,
						DocumentID:           idBytes,
						Document:             replacement,
						Op:                   op,
						HasExpectedPrev:      true,
						ExpectedPrevFound:    baseFound,
						ExpectedPrevDocument: baseDoc,
					})
					itemModified++
				}
			}
		} else {
			qp, ok := provider.(ClusterMultiShardQueryProvider)
			if !ok {
				return commandError(commandCodeBadValue, "BadValue", "routed update with non-_id filter requires ClusterMultiShardQueryProvider")
			}
			rows, err := scanMultiShardTxnCollection(ctx, qp, nil, nil, groupID, colName, s.maxFindScanDocuments())
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
			itemFailed := false
			for _, row := range rows {
				match, err := documentMatchesPlan(row.doc, item.plan)
				if err != nil {
					writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
					itemFailed = true
					break
				}
				if match && len(item.elemMatchPreds) > 0 {
					match, err = documentMatchesPositionalElemMatch(row.doc, item.elemMatchPreds)
					if err != nil {
						writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
						itemFailed = true
						break
					}
				}
				if !match {
					continue
				}
				itemCopy := item
				itemCopy.key = row.id
				replacement, changed, err := applyMongoUpdateToBSONDocument(itemCopy, row.doc)
				if err != nil {
					writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
					itemFailed = true
					break
				}
				itemMatched++
				if changed {
					op := ClusterTxnWriteUpdate
					if len(itemCopy.mutation.replace) > 0 {
						op = ClusterTxnWritePut
					}
					itemWrites = append(itemWrites, ClusterTxnWrite{
						Collection:           colName,
						DocumentID:           append([]byte(nil), row.id...),
						Document:             replacement,
						Op:                   op,
						HasExpectedPrev:      true,
						ExpectedPrevFound:    row.baseFound,
						ExpectedPrevDocument: append([]byte(nil), row.baseDoc...),
					})
					itemModified++
				}
				if !item.multi {
					break
				}
			}
			if itemFailed {
				if ordered {
					break
				}
				continue
			}
			if itemMatched == 0 && item.upsert {
				upsertDoc, err := mongoUpsertDocument(item)
				if err != nil {
					writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
					if ordered {
						break
					}
					continue
				}
				id, payload, err := prepareInsertDocument(upsertDoc, collections.DocumentFormatBSON)
				if err != nil {
					writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
					if ordered {
						break
					}
					continue
				}
				_, exists, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, nil, nil, groupID, colName, id)
				if err != nil {
					return mongoClusterMutationCommandError(err)
				}
				if exists {
					dupErr := fmt.Errorf("%w: E11000 duplicate key error collection: %s", collections.ErrDocumentExists, colName)
					writeErrors = append(writeErrors, mongoWriteError{index: i, err: dupErr})
					if ordered {
						break
					}
					continue
				}
				itemWrites = append(itemWrites, ClusterTxnWrite{
					Collection:           colName,
					DocumentID:           id,
					Document:             payload,
					Op:                   ClusterTxnWritePut,
					HasExpectedPrev:      true,
					ExpectedPrevFound:    baseFound,
					ExpectedPrevDocument: baseDoc,
				})
				itemMatched++
				itemUpserted = append(itemUpserted, mongoUpdateUpserted{
					index: i,
					id:    bson.Raw(upsertDoc).Lookup("_id"),
				})
			}
		}

		// Commit each update item independently so a subsequent unique-index
		// conflict never rolls back earlier successful updates.
		if len(itemWrites) > 0 {
			res := commitRoutedCRUDWritesWithTxnID(ctx, provider, groupID, term, retryTxnID, itemWrites)
			if res.err != nil {
				if collections.IsDuplicateKeyError(res.err) {
					writeErrors = append(writeErrors, mongoWriteError{index: i, err: res.err})
					if ordered {
						break
					}
					continue
				}
				return mapRoutedCRUDCommitError(res)
			}
		}

		matchedTotal += itemMatched
		modifiedTotal += itemModified
		upserted = append(upserted, itemUpserted...)
	}

	if len(writeErrors) > 0 {
		return marshalUpdateResponseWithWriteErrors(matchedTotal, modifiedTotal, upserted, writeErrors)
	}
	if len(upserted) > 0 {
		return marshalUpdateResponse(matchedTotal, modifiedTotal, upserted)
	}
	return marshalUpdateResponse(matchedTotal, modifiedTotal)
}

func (s *Server) clusterRoutedDeleteResponse(ctx context.Context, provider ClusterMultiShardTxnProvider, command wire.Document, sequences []wire.DocumentSequence) (wire.Document, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if doc, rejected, err := validateRoutedClusterWriteCommand(command, "delete"); rejected {
		return doc, err
	}
	collection, err := commandString(command, "delete")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	return s.executeRoutedRetryableWrite(ctx, command, sequences, "delete", db, collection, func(retryTxnID string) (wire.Document, error) {
		return s.executeClusterRoutedDelete(ctx, provider, command, sequences, db, collection, retryTxnID)
	})
}

func (s *Server) executeClusterRoutedDelete(ctx context.Context, provider ClusterMultiShardTxnProvider, command wire.Document, sequences []wire.DocumentSequence, db, collection, retryTxnID string) (wire.Document, error) {
	colName, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	deletes, err := commandDocuments(command, sequences, "deletes")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if _, _, err := mongoCommandOrdered(command); err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if retryTxnID != "" && len(deletes) > 1 {
		return commandError(commandCodeCommandNotSupported, "CommandNotSupported", errRoutedRetryMultiStmtUnsupported.Error())
	}
	if len(deletes) > defaultMaxWriteBatchSize {
		return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway delete exceeds maxWriteBatchSize %d", defaultMaxWriteBatchSize))
	}

	groupID, term, errDoc, err := resolveRoutedCRUDGroup(ctx, provider, db, collection)
	if err != nil || errDoc != nil {
		return errDoc, err
	}

	pending := make([]ClusterTxnWrite, 0, len(deletes))
	var deleted int32

	for i, del := range deletes {
		delItem, err := parseMongoDeleteItem(i, del)
		if err != nil {
			return mongoUpdateParseCommandError(err)
		}

		var (
			idBytes           []byte
			usePointRead      bool
			needsFilterVerify bool
		)
		if delItem.exactID {
			idBytes = delItem.key
			usePointRead = true
		} else if exactKey, ok := planExactIDKey(delItem.plan); ok {
			idBytes = exactKey
			usePointRead = true
			needsFilterVerify = true
		}

		if usePointRead {
			if lockErr := checkRoutedCRUDPrepareLocks(provider, groupID, colName, [][]byte{idBytes}); lockErr != nil {
				return mapRoutedCRUDCommitError(multiShard2PCResult{err: lockErr})
			}
			existing, found, baseFound, baseDoc, err := lookupMultiShardTxnDocument(ctx, provider, nil, pending, groupID, colName, idBytes)
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
			if found && needsFilterVerify {
				match, err := documentMatchesPlan(existing, delItem.plan)
				if err != nil {
					return commandError(commandCodeBadValue, "BadValue", err.Error())
				}
				if !match {
					found = false
				}
			}
			if !found {
				continue
			}
			pending = append(pending, ClusterTxnWrite{
				Collection:           colName,
				DocumentID:           idBytes,
				Op:                   ClusterTxnWriteDelete,
				HasExpectedPrev:      true,
				ExpectedPrevFound:    baseFound,
				ExpectedPrevDocument: baseDoc,
			})
			deleted++
			continue
		} else {
			qp, ok := provider.(ClusterMultiShardQueryProvider)
			if !ok {
				return commandError(commandCodeBadValue, "BadValue", "routed delete with non-_id filter requires ClusterMultiShardQueryProvider")
			}
			rows, err := scanMultiShardTxnCollection(ctx, qp, nil, pending, groupID, colName, s.maxFindScanDocuments())
			if err != nil {
				return mongoClusterMutationCommandError(err)
			}
			for _, row := range rows {
				match, err := documentMatchesPlan(row.doc, delItem.plan)
				if err != nil {
					return commandError(commandCodeBadValue, "BadValue", err.Error())
				}
				if !match {
					continue
				}
				pending = append(pending, ClusterTxnWrite{
					Collection:           colName,
					DocumentID:           append([]byte(nil), row.id...),
					Op:                   ClusterTxnWriteDelete,
					HasExpectedPrev:      true,
					ExpectedPrevFound:    row.baseFound,
					ExpectedPrevDocument: append([]byte(nil), row.baseDoc...),
				})
				deleted++
				if delItem.limit == 1 {
					break
				}
			}
		}
	}

	if len(pending) > 0 {
		res := commitRoutedCRUDWritesWithTxnID(ctx, provider, groupID, term, retryTxnID, pending)
		if res.err != nil {
			return mapRoutedCRUDCommitError(res)
		}
	}

	return marshalDeleteResponse(deleted)
}

var _ ClusterMultiShardQueryProvider = (*RaftMultiShardClusterSubmitter)(nil)

// ScanShardDocuments performs a linearizable (ReadIndex-fenced) scan of
// committed documents in collection on groupID's current leader.
func (s *RaftMultiShardClusterSubmitter) ScanShardDocuments(ctx context.Context, groupID, collection string, maxDocs int) ([][]byte, bool, error) {
	g, err := s.group(groupID)
	if err != nil {
		return nil, false, err
	}
	leader, _, err := g.ResolveLeader(ctx)
	if err != nil {
		return nil, false, err
	}
	if err := waitLeaderReadIndex(ctx, groupID, leader, 0); err != nil {
		return nil, false, err
	}
	if leader.Manager == nil {
		return nil, false, fmt.Errorf("mongogateway: group %q leader has nil CollectionManager", groupID)
	}
	col, err := leader.Manager.OpenCollection(collection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	records, truncated, err := col.ScanDocuments(maxDocs)
	if err != nil {
		return nil, false, err
	}
	out := make([][]byte, len(records))
	for i, rec := range records {
		out[i] = append([]byte(nil), rec.Document...)
	}
	return out, truncated, nil
}

type clusterShardCollectionOpener interface {
	openRoutedShardCollection(ctx context.Context, groupID, collection string) (*collections.Collection, error)
}

func (s *RaftMultiShardClusterSubmitter) openRoutedShardCollection(ctx context.Context, groupID, collection string) (*collections.Collection, error) {
	g, err := s.group(groupID)
	if err != nil {
		return nil, err
	}
	leader, _, err := g.ResolveLeader(ctx)
	if err != nil {
		return nil, err
	}
	if err := waitLeaderReadIndex(ctx, groupID, leader, 0); err != nil {
		return nil, err
	}
	if leader.Manager == nil {
		return nil, fmt.Errorf("mongogateway: group %q leader has nil CollectionManager", groupID)
	}
	return leader.Manager.OpenCollection(collection)
}

type clusterShardPrepareLockChecker interface {
	checkRoutedShardPrepareLocks(groupID, collection string, docIDs [][]byte) error
}

func (s *RaftMultiShardClusterSubmitter) checkRoutedShardPrepareLocks(groupID, collection string, docIDs [][]byte) error {
	g, err := s.group(groupID)
	if err != nil {
		return err
	}
	if g.Participant == nil || len(docIDs) == 0 {
		return nil
	}
	release, err := g.Participant.AcquireOrdinaryMutationGuard(collection, docIDs)
	if err != nil {
		return err
	}
	release()
	return nil
}
