package mongogateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const (
	commandCodeBadValue            int32 = 2
	commandCodeFailedToParse       int32 = 9
	commandCodeIllegalOperation    int32 = 20
	commandCodeNamespaceNotFound   int32 = 26
	commandCodeIndexNotFound       int32 = 27
	commandCodeCursorNotFound      int32 = 43
	commandCodeNamespaceExists     int32 = 48
	commandCodeMaxTimeMSExpired    int32 = 50
	commandCodeInvalidNamespace    int32 = 73
	commandCodeCommandNotSupported int32 = 115
	commandCodeDuplicateKey        int32 = 11000
	maxWireMessageLengthInt32Limit       = int64(1<<31 - 1)

	treeDBIndexTypeField     = "treedbIndexType"
	treeDBIndexTypeVector    = "vector"
	treeDBVectorOptionsField = "treedbVector"

	mongoDefaultVectorIndexM              = 16
	mongoDefaultVectorIndexEfConstruction = 128
	mongoDefaultVectorIndexEfSearch       = 64
)

const primaryKeyPrefixBSONValue byte = 1

var maxInt = int(^uint(0) >> 1)

func (s *Server) insertResponse(ctx context.Context, command wire.Document, sequences []wire.DocumentSequence) (wire.Document, error) {
	return s.insertResponseWithJournal(ctx, command, sequences, nil)
}

// This explicit result belongs to one accepted command; it is not a context
// flag, cached frontier, or response inferred from another worker's last commit.
type standaloneOperationJournalOutcome struct {
	completion backenddb.NativeJournalCompletion
	err        error
}

func (s *Server) insertResponseWithJournal(ctx context.Context, command wire.Document, sequences []wire.DocumentSequence, journal *standaloneOperationJournalOutcome) (wire.Document, error) {
	return s.insertResponseWithJournalOwned(ctx, command, sequences, journal, 0, nil)
}

func (s *Server) insertResponseWithJournalOwned(ctx context.Context, command wire.Document, sequences []wire.DocumentSequence, journal *standaloneOperationJournalOutcome, ownedBackingBytes uint64, consumedBody *bool) (wire.Document, error) {
	if provider, ok := s.clusterRoutedCRUDProvider(); ok {
		return s.clusterRoutedInsertResponse(ctx, provider, command, sequences)
	}
	if s.clusterSubmitterConfigured() {
		return s.clusterInsertResponse(ctx, command, sequences)
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	if doc, rejected, err := rejectTransactionalCommand(command, "insert"); rejected {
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
	name, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	documents, err := commandDocuments(command, sequences, "documents")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	ordered, _, err := mongoCommandOrdered(command)
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if len(documents) > defaultMaxWriteBatchSize {
		return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway insert exceeds maxWriteBatchSize %d", defaultMaxWriteBatchSize))
	}
	budget, err := s.newMongoWriteBudgetForCommand(ctx, command)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if err := budget.ensureMinimumResponse(); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}

	var col *collections.Collection
	format := s.DefaultCollectionOptions.DocumentFormat
	if existing, err := s.openCollectionForMutation(name); err == nil {
		col = existing
		format = existing.MetaView().Options.DocumentFormat
	} else if !errors.Is(err, collections.ErrCollectionNotFound) {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	ids, stored, allFromBody, err := prepareInsertDocumentsWithAliasing(documents, format)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if !allFromBody {
		ownedBackingBytes = 0
		consumedBody = nil
	}
	// A BSON multi-document insert takes the native atomic batch granule.  Its
	// whole target reservation is knowable after parse, before a first-write
	// collection would be created, so reject an over-cap command without that
	// otherwise observable catalog side effect.
	if len(ids) > 1 && format == collections.DocumentFormatBSON && len(ids) > s.maxMongoWriteTargets() {
		return marshalInsertResponseWithWriteErrors(0, []mongoWriteError{{index: 0, err: errors.New("Mongo gateway multi-write command exceeded its retained-target budget")}})
	}
	var releaseColdCollection func()
	defer func() {
		if releaseColdCollection != nil {
			releaseColdCollection()
		}
	}()
	if col == nil {
		// Auto-create has a catalog effect outside the insert publication.
		journal = nil
		if s.mongoWriteBeforeFirstCreateHook != nil {
			s.mongoWriteBeforeFirstCreateHook(budget)
		}
		if err := budget.checkDeadline(); err != nil {
			return mongoInsertPreMutationWriteErrorResponse(budget, 0, err)
		}
		col, releaseColdCollection, err = s.openOrCreateCollectionForFirstWrite(name)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		if actualFormat := col.MetaView().Options.DocumentFormat; actualFormat != format {
			ids, stored, allFromBody, err = prepareInsertDocumentsWithAliasing(documents, actualFormat)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			if !allFromBody {
				ownedBackingBytes = 0
				consumedBody = nil
			}
			format = actualFormat
		}
	}
	return s.runMongoInsertCommandWithJournalOwned(name, col, format, ids, stored, ordered, budget, journal, ownedBackingBytes, consumedBody)
}

// runMongoInsertCommand applies a fully parsed insert command.  A native
// InsertBatchValidatedBSON call is an intentionally non-interruptible atomic
// granule: its deadline is checked immediately before entry.  The duplicate
// fallback is item-at-a-time, so it reserves target capacity and rechecks the
// deadline before every possible side effect.
func (s *Server) runMongoInsertCommand(name string, col *collections.Collection, format collections.DocumentFormat, ids, stored [][]byte, ordered bool, budget *mongoWriteBudget) (wire.Document, error) {
	return s.runMongoInsertCommandWithJournal(name, col, format, ids, stored, ordered, budget, nil)
}

func (s *Server) runMongoInsertCommandWithJournal(name string, col *collections.Collection, format collections.DocumentFormat, ids, stored [][]byte, ordered bool, budget *mongoWriteBudget, journal *standaloneOperationJournalOutcome) (wire.Document, error) {
	return s.runMongoInsertCommandWithJournalOwned(name, col, format, ids, stored, ordered, budget, journal, 0, nil)
}

func (s *Server) runMongoInsertCommandWithJournalOwned(name string, col *collections.Collection, format collections.DocumentFormat, ids, stored [][]byte, ordered bool, budget *mongoWriteBudget, journal *standaloneOperationJournalOutcome, ownedBackingBytes uint64, consumedBody *bool) (wire.Document, error) {
	// Preserve the native batch fast path for the normal success case.  Its
	// planner rejects duplicate conflicts before publishing, so a duplicate can
	// safely fall back to the per-item path that supplies Mongo's indexed
	// ordered/unordered error envelope.
	if len(ids) > 1 && format == collections.DocumentFormatBSON {
		if err := budget.reserveTargets(len(ids)); err != nil {
			if reserveErr := budget.reserveError(); reserveErr == nil {
				return marshalInsertResponseWithWriteErrors(0, []mongoWriteError{{index: 0, err: err}})
			}
			// ensureMinimumResponse reserves this terminal slot before any
			// mutation is admitted. Never turn a runtime rejection into a
			// successful-looking n:0 response merely because ordinary error
			// capacity has already been exhausted.
			if reserveErr := budget.reserveTerminalError(); reserveErr != nil {
				return nil, reserveErr
			}
			return marshalInsertResponseWithWriteErrors(0, []mongoWriteError{{index: 0, err: err}})
		}
		if batchErr := runMongoInsertBatchValidatedBSONWithJournalOwned(col, ids, stored, budget, journal, ownedBackingBytes, consumedBody); batchErr == nil {
			return marshalInsertResponseWithWriteErrors(int32(len(ids)), nil)
		} else if (journal != nil && journal.completion.Selected()) || errors.Is(batchErr, collections.ErrCommitAmbiguous) || backenddb.CommitPublicationAccepted(batchErr) {
			return mongoInsertCommandError(batchErr)
		} else {
			// A non-ambiguous native batch failure is pre-publication. This includes
			// duplicate conflicts, item/planning failures, and finite COW capacity
			// refusals. Give the atomic reservation back; on COW capacity refusal,
			// split into bounded sub-batches rather than falling straight to N
			// single-document commits.
			budget.refundTargets(len(ids))
			if isPrePublicationCOWCapacityError(batchErr) {
				return s.runMongoInsertChunkedBSON(col, ids, stored, ordered, budget)
			}
		}
	}
	inserted := int32(0)
	writeErrors := make([]mongoWriteError, 0)
	for i := range ids {
		if err := budget.reserveTarget(); err != nil {
			if reserveErr := budget.reserveError(); reserveErr == nil {
				writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
			} else {
				if terminalErr := budget.reserveTerminalError(); terminalErr != nil {
					return nil, terminalErr
				}
				writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
			}
			break
		}
		var err error
		if format == collections.DocumentFormatBSON {
			if len(ids) == 1 {
				err = s.runMongoInsertCoalesced(name, col, ids[i], stored[i], budget, journal)
			} else {
				err = runMongoInsertOne(col, ids[i], stored[i])
			}
		} else {
			_, err = col.InsertBatchFromWire(ids[i:i+1], stored[i:i+1])
		}
		if err == nil {
			inserted++
			continue
		}
		// A collection can report an error after publishing a document (for
		// example while maintaining an auxiliary index).  That outcome is not a
		// normal per-item write failure: continuing an unordered command would
		// make the caller unable to tell which writes may have committed.
		if errors.Is(err, collections.ErrCommitAmbiguous) {
			return mongoCommitAmbiguousCommandError(err)
		}
		if reserveErr := budget.reserveError(); reserveErr != nil {
			if terminalErr := budget.reserveTerminalError(); terminalErr != nil {
				return nil, terminalErr
			}
			writeErrors = append(writeErrors, mongoWriteError{index: i, err: reserveErr})
			break
		}
		writeErrors = append(writeErrors, mongoWriteError{index: i, err: err})
		if ordered {
			break
		}
	}
	return marshalInsertResponseWithWriteErrors(inserted, writeErrors)
}

const mongoInsertCapacityMinChunkSize = 64

func isPrePublicationCOWCapacityError(err error) bool {
	return errors.Is(err, memtable.ErrCOWCapacity) &&
		!errors.Is(err, collections.ErrCommitAmbiguous) &&
		!backenddb.CommitPublicationAccepted(err)
}

func runMongoInsertBatchValidatedBSON(col *collections.Collection, ids, stored [][]byte, budget *mongoWriteBudget) error {
	if budget != nil && budget.insertBatchValidatedBSONHook != nil {
		return budget.insertBatchValidatedBSONHook(ids, stored)
	}
	return col.InsertBatchValidatedBSONNoResultIDs(ids, stored)
}

func runMongoInsertBatchValidatedBSONWithJournal(col *collections.Collection, ids, stored [][]byte, budget *mongoWriteBudget, journal *standaloneOperationJournalOutcome) error {
	return runMongoInsertBatchValidatedBSONWithJournalOwned(col, ids, stored, budget, journal, 0, nil)
}

func runMongoInsertBatchValidatedBSONWithJournalOwned(col *collections.Collection, ids, stored [][]byte, budget *mongoWriteBudget, journal *standaloneOperationJournalOutcome, ownedBackingBytes uint64, consumedBody *bool) error {
	if budget != nil && budget.insertBatchValidatedBSONHook != nil {
		return budget.insertBatchValidatedBSONHook(ids, stored)
	}
	if journal == nil {
		if consumedBody != nil && len(stored) >= 256 {
			consumed, err := col.InsertBatchValidatedBSONOwnedNoResultIDs(ids, stored, ownedBackingBytes)
			if consumed {
				*consumedBody = true
			}
			return err
		}
		return col.InsertBatchValidatedBSONNoResultIDs(ids, stored)
	}
	var (
		completion backenddb.NativeJournalCompletion
		consumed   bool
		err        error
	)
	if consumedBody != nil && len(stored) >= 256 {
		completion, consumed, err = col.InsertBatchValidatedBSONOwnedNoResultIDsWithJournalReceipt(ids, stored, ownedBackingBytes)
		if consumed {
			*consumedBody = true
		}
	} else {
		completion, err = col.InsertBatchValidatedBSONNoResultIDsWithJournalReceipt(ids, stored)
	}
	if completion.Selected() && (err == nil || completion.Installed() || completion.Attempted() || completion.AssignedLSN() != 0) {
		journal.completion, journal.err = completion, err
		if completion.Installed() {
			return nil
		}
		return err
	}
	return err
}

// runMongoInsertChunkedBSON handles pre-publication COW capacity refusals for
// multi-document BSON inserts by halving the batch size into bounded sub-batches
// down to mongoInsertCapacityMinChunkSize before ever falling back to per-item
// inserts for a failing chunk. It preserves mongoWriteBudget reservations,
// cumulative inserted counts, globally offset writeErrors indices, ordered vs
// unordered stop rules, immediate ErrCommitAmbiguous aborts, and standalone
// write_concern fencing (leaving operationJournal unselected).
func (s *Server) runMongoInsertChunkedBSON(col *collections.Collection, ids, stored [][]byte, ordered bool, budget *mongoWriteBudget) (wire.Document, error) {
	chunkSize := len(ids) / 2
	if chunkSize < 1 {
		chunkSize = 1
	}
	if chunkSize >= defaultMaxWriteBatchSize {
		chunkSize = defaultMaxWriteBatchSize / 2
	}
	inserted := int32(0)
	writeErrors := make([]mongoWriteError, 0)
	for offset := 0; offset < len(ids); {
		chunkLen := chunkSize
		if remaining := len(ids) - offset; remaining < chunkLen {
			chunkLen = remaining
		}
		if budget != nil && budget.beforeInsertChunkHook != nil {
			budget.beforeInsertChunkHook(offset, chunkLen)
		}
		if err := budget.reserveTargets(chunkLen); err != nil {
			if reserveErr := budget.reserveError(); reserveErr == nil {
				writeErrors = append(writeErrors, mongoWriteError{index: offset, err: err})
			} else {
				if terminalErr := budget.reserveTerminalError(); terminalErr != nil {
					return nil, terminalErr
				}
				writeErrors = append(writeErrors, mongoWriteError{index: offset, err: err})
			}
			return marshalInsertResponseWithWriteErrors(inserted, writeErrors)
		}
		end := offset + chunkLen
		chunkErr := runMongoInsertBatchValidatedBSON(col, ids[offset:end], stored[offset:end], budget)
		if chunkErr == nil {
			inserted += int32(chunkLen)
			offset = end
			continue
		}
		if errors.Is(chunkErr, collections.ErrCommitAmbiguous) || backenddb.CommitPublicationAccepted(chunkErr) {
			return mongoInsertCommandError(chunkErr)
		}
		if chunkLen == 1 {
			if reserveErr := budget.reserveError(); reserveErr != nil {
				if terminalErr := budget.reserveTerminalError(); terminalErr != nil {
					return nil, terminalErr
				}
				writeErrors = append(writeErrors, mongoWriteError{index: offset, err: reserveErr})
				return marshalInsertResponseWithWriteErrors(inserted, writeErrors)
			}
			writeErrors = append(writeErrors, mongoWriteError{index: offset, err: chunkErr})
			if ordered {
				return marshalInsertResponseWithWriteErrors(inserted, writeErrors)
			}
			offset = end
			continue
		}
		budget.refundTargets(chunkLen)
		if isPrePublicationCOWCapacityError(chunkErr) && chunkLen > mongoInsertCapacityMinChunkSize {
			nextSize := chunkLen / 2
			if nextSize < mongoInsertCapacityMinChunkSize {
				nextSize = mongoInsertCapacityMinChunkSize
			}
			if nextSize < chunkLen {
				chunkSize = nextSize
				continue
			}
		}
		for localIdx := 0; localIdx < chunkLen; localIdx++ {
			globalIdx := offset + localIdx
			if err := budget.reserveTarget(); err != nil {
				if reserveErr := budget.reserveError(); reserveErr == nil {
					writeErrors = append(writeErrors, mongoWriteError{index: globalIdx, err: err})
				} else {
					if terminalErr := budget.reserveTerminalError(); terminalErr != nil {
						return nil, terminalErr
					}
					writeErrors = append(writeErrors, mongoWriteError{index: globalIdx, err: err})
				}
				return marshalInsertResponseWithWriteErrors(inserted, writeErrors)
			}
			err := runMongoInsertOne(col, ids[globalIdx], stored[globalIdx])
			if err == nil {
				inserted++
				continue
			}
			if errors.Is(err, collections.ErrCommitAmbiguous) {
				return mongoCommitAmbiguousCommandError(err)
			}
			if reserveErr := budget.reserveError(); reserveErr != nil {
				if terminalErr := budget.reserveTerminalError(); terminalErr != nil {
					return nil, terminalErr
				}
				writeErrors = append(writeErrors, mongoWriteError{index: globalIdx, err: reserveErr})
				return marshalInsertResponseWithWriteErrors(inserted, writeErrors)
			}
			writeErrors = append(writeErrors, mongoWriteError{index: globalIdx, err: err})
			if ordered {
				return marshalInsertResponseWithWriteErrors(inserted, writeErrors)
			}
		}
		offset = end
	}
	return marshalInsertResponseWithWriteErrors(inserted, writeErrors)
}

// mongoInsertPreMutationWriteErrorResponse reports an indexed runtime stop
// discovered after full parsing but before a missing namespace is created.
// The terminal response reservation is retained even at the smallest valid
// envelope, so a deadline never becomes a misleading successful n:0 result.
func mongoInsertPreMutationWriteErrorResponse(budget *mongoWriteBudget, index int, runErr error) (wire.Document, error) {
	if reserveErr := budget.reserveError(); reserveErr == nil {
		return marshalInsertResponseWithWriteErrors(0, []mongoWriteError{{index: index, err: runErr}})
	}
	if terminalErr := budget.reserveTerminalError(); terminalErr != nil {
		return nil, terminalErr
	}
	return marshalInsertResponseWithWriteErrors(0, []mongoWriteError{{index: index, err: runErr}})
}

// mongoUpdatePreMutationWriteErrorsResponse is the update counterpart used
// for a runtime deadline discovered after full parse/admission but before
// first catalog creation. Missing-collection preview errors have not consumed
// the real budget yet, so reserve them in stable order before adding the
// terminal deadline error. This preserves unordered outcomes without a
// catalog side effect.
func mongoUpdatePreMutationWriteErrorsResponse(budget *mongoWriteBudget, previewErrors []mongoWriteError, index int, runErr error) (wire.Document, error) {
	writeErrors := make([]mongoWriteError, 0, len(previewErrors)+1)
	for _, writeErr := range append(previewErrors, mongoWriteError{index: index, err: runErr}) {
		if reserveErr := budget.reserveError(); reserveErr == nil {
			writeErrors = append(writeErrors, writeErr)
			continue
		}
		if terminalErr := budget.reserveTerminalError(); terminalErr != nil {
			return nil, terminalErr
		}
		writeErrors = append(writeErrors, writeErr)
		break
	}
	return marshalUpdateResponseWithWriteErrors(0, 0, nil, writeErrors)
}

func mongoInsertCommandError(err error) (wire.Document, error) {
	if errors.Is(err, collections.ErrCommitAmbiguous) {
		return mongoCommitAmbiguousCommandError(err)
	}
	code, codeName := commandCodeBadValue, "BadValue"
	if collections.IsDuplicateKeyError(err) {
		code, codeName = commandCodeDuplicateKey, "DuplicateKey"
	}
	return commandError(code, codeName, err.Error())
}

func mongoCommitAmbiguousCommandError(err error) (wire.Document, error) {
	return commandError(commandCodeShutdownInProgress, "ShutdownInProgress", err.Error())
}

func prepareInsertDocuments(documents []wire.Document, format collections.DocumentFormat) ([][]byte, [][]byte, error) {
	ids, stored, _, err := prepareInsertDocumentsWithAliasing(documents, format)
	return ids, stored, err
}

// prepareInsertDocumentsWithAliasing returns allFromBody == true only when
// every returned stored[i] slice directly aliases documents[i] (i.e., BSON
// batch with no generated _id re-marshaling), so callers can safely decide
// whether the shared request body can be adopted zero-copy under COW budget.
func prepareInsertDocumentsWithAliasing(documents []wire.Document, format collections.DocumentFormat) ([][]byte, [][]byte, bool, error) {
	ids := make([][]byte, len(documents))
	stored := make([][]byte, len(documents))
	if format == collections.DocumentFormatBSON && len(documents) > 1 {
		// Pack all primary keys into a single contiguous arena (1 allocation
		// instead of N) and fast-path first-element _id lookup.
		var keyArena []byte
		allFromBody := true
		for i, doc := range documents {
			raw := bson.Raw(doc)
			id := lookupDocumentIDFast(raw)
			if id.IsZero() {
				var decoded bson.D
				if err := bson.Unmarshal(raw, &decoded); err != nil {
					return nil, nil, false, err
				}
				decoded = append(bson.D{{Key: "_id", Value: bson.NewObjectID()}}, decoded...)
				encoded, err := bson.Marshal(decoded)
				if err != nil {
					return nil, nil, false, err
				}
				raw = bson.Raw(encoded)
				id = lookupDocumentIDFast(raw)
				allFromBody = false
			}
			if id.IsZero() {
				return nil, nil, false, errors.New("Mongo document _id is required")
			}
			if id.Type == bson.TypeArray {
				return nil, nil, false, errors.New("Mongo document _id cannot be an array")
			}
			if err := id.Validate(); err != nil {
				return nil, nil, false, err
			}
			if keyArena == nil {
				estPerKey := len(id.Value) + 2
				if estPerKey < 16 {
					estPerKey = 16
				}
				keyArena = make([]byte, 0, len(documents)*estPerKey)
			}
			start := len(keyArena)
			keyArena = append(keyArena, primaryKeyPrefixBSONValue, byte(id.Type))
			keyArena = append(keyArena, id.Value...)
			ids[i] = keyArena[start:len(keyArena):len(keyArena)]
			stored[i] = raw
		}
		return ids, stored, allFromBody, nil
	}
	for i, doc := range documents {
		key, encoded, err := prepareInsertDocument(doc, format)
		if err != nil {
			return nil, nil, false, err
		}
		ids[i] = key
		stored[i] = encoded
	}
	return ids, stored, false, nil
}

// lookupDocumentIDFast checks whether the first element of raw is "_id" in O(1)
// before falling back to bson.Raw.Lookup("_id").
func lookupDocumentIDFast(raw bson.Raw) bson.RawValue {
	if len(raw) >= 10 && raw[len(raw)-1] == 0 {
		body := raw[4 : len(raw)-1]
		// Element layout: [type(1)][key("_id\x00")(4)][value...]
		if len(body) >= 5 && body[1] == '_' && body[2] == 'i' && body[3] == 'd' && body[4] == 0 {
			elem, _, ok := bsoncore.ReadElement(body)
			if ok && len(elem) >= 5 {
				return bson.RawValue{Type: bson.Type(elem[0]), Value: elem[5:]}
			}
		}
	}
	return raw.Lookup("_id")
}

type mongoInsertCoalescer struct {
	maxDelay  time.Duration
	maxBatch  int
	idleTTL   time.Duration
	requests  chan mongoInsertCoalescerRequest
	stoppedCh chan struct{}
	done      chan struct{}
	server    *Server
	name      string

	mu        sync.RWMutex
	stopped   bool
	enqueueMu sync.Mutex
}

type mongoInsertCoalescerRequest struct {
	col      *collections.Collection
	id       []byte
	stored   []byte
	deadline time.Time
	journal  *standaloneOperationJournalOutcome
	done     chan mongoInsertCoalescerResult
}

type mongoInsertCoalescerResult struct {
	err error
}

func (s *Server) runMongoInsertCoalesced(name string, col *collections.Collection, id, stored []byte, budget *mongoWriteBudget, journal *standaloneOperationJournalOutcome) error {
	if err := budget.checkDeadline(); err != nil {
		return err
	}
	if col == nil {
		return runMongoInsertOneWithJournal(col, id, stored, journal)
	}
	coalescer := s.mongoInsertCoalescer(name)
	if coalescer == nil {
		return runMongoInsertOneWithJournal(col, id, stored, journal)
	}
	done := make(chan mongoInsertCoalescerResult, 1)
	// The waiting handler retains request BSON through publication and cleanup.
	if !coalescer.enqueue(mongoInsertCoalescerRequest{col: col, id: id, stored: stored, deadline: budget.deadline, journal: journal, done: done}) {
		if err := budget.checkDeadline(); err != nil {
			return err
		}
		return runMongoInsertOneWithJournal(col, id, stored, journal)
	}
	return coalescer.waitForInsertResult(done).err
}

// The optional destination belongs to this waiting command. The original small
// completion channel establishes happens-before for its worker-written fields;
// plain requests keep the original channel payload and allocate no destination.
func runMongoInsertOneWithJournal(col *collections.Collection, id, stored []byte, journal *standaloneOperationJournalOutcome) error {
	if journal == nil {
		return runMongoInsertOne(col, id, stored)
	}
	if col == nil {
		journal.err = errCollectionMissingForInsert()
		return journal.err
	}
	result, completion, err := col.InsertBatchValidatedBSONWithJournalReceipt([][]byte{id}, [][]byte{stored})
	logicalErr := err
	if completion.Installed() {
		logicalErr = checkMongoInsertReceiptMembers(result, [][]byte{id})
		if logicalErr != nil {
			err = errors.Join(err, logicalErr)
			completion = completion.WithoutSuccess()
		}
	}
	journal.completion, journal.err = completion, err
	return logicalErr
}

func runMongoInsertOne(col *collections.Collection, id, stored []byte) error {
	if col == nil {
		return errCollectionMissingForInsert()
	}
	_, err := col.InsertBatchValidatedBSON([][]byte{id}, [][]byte{stored})
	return err
}

func errCollectionMissingForInsert() error {
	return errors.New("Mongo gateway insert collection handle is not configured")
}

func (c *mongoInsertCoalescer) waitForInsertResult(done chan mongoInsertCoalescerResult) mongoInsertCoalescerResult {
	select {
	case result := <-done:
		return result
	default:
	}
	if c == nil || c.done == nil {
		return <-done
	}
	select {
	case result := <-done:
		return result
	case <-c.done:
		select {
		case result := <-done:
			return result
		default:
			return mongoInsertCoalescerResult{err: errors.New("mongo gateway insert coalescer stopped before completing request")}
		}
	}
}

func (s *Server) mongoInsertCoalescer(name string) *mongoInsertCoalescer {
	if s == nil || s.InsertCoalescingMaxBatch <= 1 || s.InsertCoalescingMaxDelay < 0 {
		return nil
	}
	maxBatch := clampInsertCoalescingMaxBatch(s.InsertCoalescingMaxBatch)
	if maxBatch <= 1 {
		return nil
	}
	maxDelay := s.InsertCoalescingMaxDelay
	idleTTL := s.InsertCoalescingIdleTTL
	if idleTTL == 0 {
		idleTTL = defaultInsertCoalescingIdleTTL
	}
	s.insertMu.Lock()
	defer s.insertMu.Unlock()
	if s.closed.Load() {
		return nil
	}
	if s.insertCoalescers == nil {
		s.insertCoalescers = make(map[string]*mongoInsertCoalescer)
	}
	if coalescer := s.insertCoalescers[name]; coalescer != nil {
		return coalescer
	}
	coalescer := &mongoInsertCoalescer{
		maxDelay:  maxDelay,
		maxBatch:  maxBatch,
		idleTTL:   idleTTL,
		requests:  make(chan mongoInsertCoalescerRequest, maxBatch*4),
		stoppedCh: make(chan struct{}),
		done:      make(chan struct{}),
		server:    s,
		name:      name,
	}
	s.insertCoalescers[name] = coalescer
	go coalescer.run()
	return coalescer
}

func clampInsertCoalescingMaxBatch(maxBatch int) int {
	if maxBatch > maxInsertCoalescingBatch {
		return maxInsertCoalescingBatch
	}
	return maxBatch
}

func (c *mongoInsertCoalescer) enqueue(req mongoInsertCoalescerRequest) bool {
	if c == nil {
		return false
	}
	for {
		c.enqueueMu.Lock()
		c.mu.RLock()
		if c.stopped || c.requests == nil {
			c.mu.RUnlock()
			c.enqueueMu.Unlock()
			return false
		}
		requests := c.requests
		stoppedCh := c.stoppedCh
		select {
		case requests <- req:
			c.mu.RUnlock()
			c.enqueueMu.Unlock()
			return true
		default:
		}
		c.mu.RUnlock()
		c.enqueueMu.Unlock()

		select {
		case <-stoppedCh:
			return false
		case <-time.After(time.Millisecond):
		}
	}
}

func (c *mongoInsertCoalescer) stop() {
	if c == nil {
		return
	}
	_ = c.closeRequests()
	if c.done != nil {
		<-c.done
	}
}

func (c *mongoInsertCoalescer) closeRequests() bool {
	c.enqueueMu.Lock()
	defer c.enqueueMu.Unlock()
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return false
	}
	if c.stoppedCh == nil {
		c.stoppedCh = make(chan struct{})
	}
	c.stopped = true
	close(c.stoppedCh)
	close(c.requests)
	c.mu.Unlock()
	return true
}

func (c *mongoInsertCoalescer) retireIdle() bool {
	if c == nil {
		return false
	}
	stopped := false
	if c.server != nil {
		c.server.insertMu.Lock()
		if c.server.insertCoalescers != nil && c.server.insertCoalescers[c.name] == c {
			stopped = c.closeRequests()
			delete(c.server.insertCoalescers, c.name)
		}
		c.server.insertMu.Unlock()
	} else {
		stopped = c.closeRequests()
	}
	if !stopped {
		if c.isStopped() {
			c.drainRequestsDirect()
			return true
		}
		return false
	}
	c.drainRequestsDirect()
	return true
}

func (c *mongoInsertCoalescer) isStopped() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stopped
}

func (c *mongoInsertCoalescer) markStopped() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.stopped = true
	c.mu.Unlock()
}

func (c *mongoInsertCoalescer) drainRequestsDirect() {
	for req := range c.requests {
		runMongoInsertCoalescerSequential([]mongoInsertCoalescerRequest{req})
	}
}

func (c *mongoInsertCoalescer) run() {
	defer func() {
		c.markStopped()
		if c.done != nil {
			close(c.done)
		}
	}()
	var idle <-chan time.Time
	var timer *time.Timer
	if c.idleTTL > 0 {
		timer = time.NewTimer(c.idleTTL)
		idle = timer.C
		defer timer.Stop()
	}
	resetIdle := func() {
		if timer == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(c.idleTTL)
	}
	for {
		select {
		case first, ok := <-c.requests:
			if !ok {
				return
			}
			c.runBatchStartingWith(first)
			resetIdle()
		case <-idle:
			if c.retireIdle() {
				return
			}
			resetIdle()
		case <-c.stoppedCh:
			c.drainRequestsDirect()
			return
		}
	}
}

func (c *mongoInsertCoalescer) runBatchStartingWith(first mongoInsertCoalescerRequest) {
	batch := []mongoInsertCoalescerRequest{first}
	if c.maxDelay > 0 {
		timer := time.NewTimer(c.maxDelay)
	collect:
		for len(batch) < c.maxBatch {
			select {
			case req, ok := <-c.requests:
				if !ok {
					break collect
				}
				batch = append(batch, req)
			case <-timer.C:
				break collect
			case <-c.stoppedCh:
				break collect
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}
	for len(batch) < c.maxBatch {
		select {
		case req, ok := <-c.requests:
			if !ok {
				goto drained
			}
			batch = append(batch, req)
		case <-c.stoppedCh:
			goto drained
		default:
			goto drained
		}
	}
drained:
	c.runBatch(batch)
}

func (c *mongoInsertCoalescer) runBatch(batch []mongoInsertCoalescerRequest) {
	limit := int(wire.DefaultMaxMessageLength)
	if c.server != nil {
		limit = int(c.server.maxMessageLength())
	}
	// Independent wire requests must not become an unbounded byte-sized native
	// transaction merely because the request-count limit permits a large group.
	// A single request keeps its own validation and outcome; splitting changes
	// only which independent requests share the existing insert planner.
	for len(batch) != 0 {
		end, bytes := 0, 0
		for end < len(batch) {
			n := len(batch[end].stored) + len(batch[end].id) + 8
			if end != 0 && n > limit-bytes {
				break
			}
			bytes += n
			end++
		}
		c.runInsertBatch(batch[:end])
		batch = batch[end:]
	}
}

func (c *mongoInsertCoalescer) runInsertBatch(batch []mongoInsertCoalescerRequest) {
	batch = filterExpiredMongoInsertCoalescerRequests(batch)
	if len(batch) == 0 {
		return
	}
	if len(batch) == 1 ||
		mongoInsertCoalescerHasDuplicateKeys(batch) ||
		!mongoInsertCoalescerUsesSingleCollection(batch) {
		runMongoInsertCoalescerSequential(batch)
		return
	}
	ids := make([][]byte, len(batch))
	stored := make([][]byte, len(batch))
	for i, req := range batch {
		ids[i] = req.id
		stored[i] = req.stored
	}
	var completion backenddb.NativeJournalCompletion
	var err, journalErr error
	journal := false
	for _, req := range batch {
		journal = journal || req.journal != nil
	}
	if journal {
		var result [][]byte
		result, completion, err = batch[0].col.InsertBatchValidatedBSONWithJournalReceipt(ids, stored)
		journalErr = err
		if completion.Installed() {
			err = checkMongoInsertReceiptMembers(result, ids)
			if err != nil {
				journalErr = errors.Join(journalErr, err)
				completion = completion.WithoutSuccess()
			}
		}
	} else {
		_, err = batch[0].col.InsertBatchValidatedBSON(ids, stored)
	}
	if err != nil {
		if !completion.Selected() && (collections.IsDuplicateKeyError(err) || errors.Is(err, collections.ErrMutationNotAccepted)) && !errors.Is(err, collections.ErrCommitAmbiguous) {
			runMongoInsertCoalescerSequential(batch)
			return
		}
	}
	completeMongoInsertCoalescerBatch(batch, mongoInsertCoalescerResult{err: err}, completion, journalErr)
}

// The native producer returns a checked, ordered ID result for an atomic
// batch. Verify exact membership before distributing its operation receipt.
func checkMongoInsertReceiptMembers(inserted, requested [][]byte) error {
	if len(inserted) != len(requested) {
		return fmt.Errorf("mongo gateway journal insert results=%d want %d", len(inserted), len(requested))
	}
	for i, id := range inserted {
		if !bytes.Equal(id, requested[i]) {
			return fmt.Errorf("mongo gateway journal insert result ID mismatch at index %d", i)
		}
	}
	return nil
}

// A coalescer can wait behind unrelated traffic.  Drop requests whose command
// deadline elapsed while waiting before the worker enters any mutation granule.
func filterExpiredMongoInsertCoalescerRequests(batch []mongoInsertCoalescerRequest) []mongoInsertCoalescerRequest {
	kept := batch[:0]
	for _, req := range batch {
		if !req.deadline.IsZero() && time.Now().After(req.deadline) {
			req.done <- mongoInsertCoalescerResult{err: errors.New("Mongo gateway multi-write command exceeded its execution-time budget")}
			continue
		}
		kept = append(kept, req)
	}
	return kept
}

func completeMongoInsertCoalescerBatch(batch []mongoInsertCoalescerRequest, result mongoInsertCoalescerResult, completion backenddb.NativeJournalCompletion, journalErr error) {
	for _, req := range batch {
		if req.journal != nil {
			req.journal.completion, req.journal.err = completion, journalErr
		}
		req.done <- result
	}
}

func mongoInsertCoalescerHasDuplicateKeys(batch []mongoInsertCoalescerRequest) bool {
	seen := make(map[string]struct{}, len(batch))
	for _, req := range batch {
		key := string(req.id)
		if _, ok := seen[key]; ok {
			return true
		}
		seen[key] = struct{}{}
	}
	return false
}

func mongoInsertCoalescerUsesSingleCollection(batch []mongoInsertCoalescerRequest) bool {
	if len(batch) == 0 {
		return true
	}
	col := batch[0].col
	if col == nil {
		return false
	}
	for _, req := range batch[1:] {
		if !col.SameCachedCatalog(req.col) {
			return false
		}
	}
	return true
}

func runMongoInsertCoalescerSequential(batch []mongoInsertCoalescerRequest) {
	for _, req := range batch {
		if !req.deadline.IsZero() && time.Now().After(req.deadline) {
			req.done <- mongoInsertCoalescerResult{err: errors.New("Mongo gateway multi-write command exceeded its execution-time budget")}
			continue
		}
		req.done <- mongoInsertCoalescerResult{err: runMongoInsertOneWithJournal(req.col, req.id, req.stored, req.journal)}
	}
}

type rawCursorDocumentsResponse struct {
	ns       string
	cursorID int64
	batchKey string
	batch    []wire.Document
}

type findResponsePayloadKind uint8

const (
	findResponsePayloadDocument findResponsePayloadKind = iota
	findResponsePayloadRaw
	findResponsePayloadIndexedRange
)

type findResponsePayload struct {
	kind         findResponsePayloadKind
	document     wire.Document
	raw          rawCursorDocumentsResponse
	indexedRange indexedRangeCursorResponse
}

func (p findResponsePayload) marshalDocument() (wire.Document, error) {
	switch p.kind {
	case findResponsePayloadRaw:
		return marshalCursorDocumentsResponseWithID(p.raw.ns, p.raw.cursorID, p.raw.batchKey, p.raw.batch)
	case findResponsePayloadIndexedRange:
		return p.indexedRange.marshalDocument()
	default:
		return p.documentPayload()
	}
}

func (p findResponsePayload) marshalMsg(requestID, responseTo int32) ([]byte, error) {
	return p.marshalMsgIntoWithMaxLength(nil, requestID, responseTo, wire.DefaultMaxMessageLength)
}

func (p findResponsePayload) marshalMsgInto(dst []byte, requestID, responseTo int32) ([]byte, error) {
	return p.marshalMsgIntoWithMaxLength(dst, requestID, responseTo, wire.DefaultMaxMessageLength)
}

func (p findResponsePayload) marshalMsgIntoWithMaxLength(dst []byte, requestID, responseTo int32, maxMessageLength int) ([]byte, error) {
	switch p.kind {
	case findResponsePayloadRaw:
		return marshalCursorDocumentsMsgResponseWithIDInto(dst, requestID, responseTo, p.raw.ns, p.raw.cursorID, p.raw.batchKey, p.raw.batch, maxMessageLength)
	case findResponsePayloadIndexedRange:
		return p.indexedRange.marshalMsgIntoWithMaxLength(dst, requestID, responseTo, maxMessageLength)
	default:
		if _, err := p.documentPayload(); err != nil {
			return dst, err
		}
		if maxMessageLength <= 0 || maxMessageLength > wire.DefaultMaxMessageLength {
			maxMessageLength = wire.DefaultMaxMessageLength
		}
		base := len(dst)
		msg, err := wire.AppendMsgMessage(dst, requestID, responseTo, 0, p.document)
		if err != nil {
			return dst[:base], err
		}
		messageLength := len(msg) - base
		if messageLength > maxMessageLength {
			return msg[:base], fmt.Errorf("%w: length=%d max=%d", wire.ErrMessageTooLarge, messageLength, maxMessageLength)
		}
		return msg, nil
	}
}

func (p findResponsePayload) documentPayload() (wire.Document, error) {
	if p.document == nil {
		return nil, errors.New("mongo gateway: find response payload missing document")
	}
	if p.raw.ns != "" || p.raw.cursorID != 0 || p.raw.batchKey != "" || p.raw.batch != nil ||
		p.indexedRange.col != nil || p.indexedRange.server != nil || p.indexedRange.ns != "" ||
		p.indexedRange.indexName != "" || p.indexedRange.batchKey != "" || p.indexedRange.maxBatchBytes != 0 ||
		p.indexedRange.cursorOwner != 0 || p.indexedRange.singleBatch || !zeroIndexRangeOptions(p.indexedRange.opts) {
		return nil, fmt.Errorf("mongo gateway: find response payload kind mismatch: kind=%d raw.ns=%q raw.cursorID=%d raw.batchKey=%q raw.batch=%t indexedRange.ns=%q indexedRange.indexName=%q indexedRange.batchKey=%q indexedRange.maxBatchBytes=%d indexedRange.cursorOwner=%d indexedRange.singleBatch=%t indexedRange.optsSet=%t indexedRange.col=%t indexedRange.server=%t",
			p.kind, p.raw.ns, p.raw.cursorID, p.raw.batchKey, p.raw.batch != nil, p.indexedRange.ns, p.indexedRange.indexName, p.indexedRange.batchKey, p.indexedRange.maxBatchBytes, p.indexedRange.cursorOwner, p.indexedRange.singleBatch, !zeroIndexRangeOptions(p.indexedRange.opts), p.indexedRange.col != nil, p.indexedRange.server != nil)
	}
	return p.document, nil
}

func zeroIndexRangeOptions(opts collections.IndexRangeOptions) bool {
	return opts.Limit == 0 && !opts.Desc && opts.Lower.Value == nil && !opts.Lower.Inclusive && !opts.Lower.Unbounded &&
		opts.Upper.Value == nil && !opts.Upper.Inclusive && !opts.Upper.Unbounded
}

func (s *Server) findResponse(ctx context.Context, command wire.Document, cursorOwner int64) (wire.Document, error) {
	payload, err := s.findResponsePayload(ctx, command, cursorOwner)
	if err != nil {
		return nil, err
	}
	doc, err := payload.marshalDocument()
	if err != nil && payload.kind == findResponsePayloadIndexedRange {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	return doc, err
}

func (s *Server) findMsgResponse(ctx context.Context, command wire.Document, requestID, responseTo int32, cursorOwner int64) ([]byte, error) {
	msg, _, err := s.findMsgResponseInto(ctx, nil, command, requestID, responseTo, cursorOwner)
	return msg, err
}

func (s *Server) findMsgResponseInto(ctx context.Context, dst []byte, command wire.Document, requestID, responseTo int32, cursorOwner int64) ([]byte, bool, error) {
	// handleMsgInto performs admission before selecting this optimized encoder.
	// Keep the check here too so a future direct caller cannot turn this helper
	// into a wire-level authentication bypass.
	if s.authenticationRequired() && !s.authenticated(cursorOwner) {
		doc, err := commandError(13, "Unauthorized", "Authentication required")
		if err != nil {
			return nil, false, err
		}
		msg, err := wire.AppendMsgMessage(dst, requestID, responseTo, 0, doc)
		return msg, false, err
	}
	if s.authenticationRequired() {
		if _, doc, err, allowed := s.authorizeCommand("find", command, cursorOwner); !allowed {
			if err != nil {
				return nil, false, err
			}
			msg, err := wire.AppendMsgMessage(dst, requestID, responseTo, 0, doc)
			return msg, false, err
		}
	}
	if !s.clusterMultiShardTxnSupported() {
		if msg, handled, err := s.tryFastPrimaryIDFindMsgResponseInto(ctx, dst, command, requestID, responseTo); handled {
			return msg, err == nil, err
		}
		if msg, handled, err := s.tryFastEqualityFindMsgResponseInto(ctx, dst, command, requestID, responseTo); handled {
			return msg, err == nil, err
		}
	}
	payload, err := s.findResponsePayload(ctx, command, cursorOwner)
	if err != nil {
		return nil, false, err
	}
	base := len(dst)
	msg, err := payload.marshalMsgIntoWithMaxLength(dst, requestID, responseTo, int(s.maxMessageLength()))
	if err != nil && payload.kind == findResponsePayloadIndexedRange {
		doc, docErr := commandError(commandCodeBadValue, "BadValue", err.Error())
		if docErr != nil {
			return nil, false, docErr
		}
		msg, err = wire.AppendMsgMessage(dst[:base], requestID, responseTo, 0, doc)
		return msg, false, err
	}
	if err != nil {
		return msg, false, err
	}
	responseOK := true
	if payload.kind != findResponsePayloadRaw && payload.kind != findResponsePayloadIndexedRange {
		responseOK = commandResponseOK(payload.document)
	}
	return msg, responseOK, nil
}

const fastPrimaryIDFindMaxFlatProjectionFields = 16

type fastPrimaryIDFindScratch struct {
	keyBuf  []byte
	docBuf  []byte
	projBuf []byte
}

var fastPrimaryIDFindScratchPool = sync.Pool{
	New: func() any {
		return &fastPrimaryIDFindScratch{
			keyBuf: make([]byte, 0, 128),
			docBuf: make([]byte, 0, fastPrimaryFindDocBufInitCap),
		}
	},
}

type fastFlatProjection struct {
	present   bool
	mode      projectionMode
	includeID bool
	numFields int
	fields    [fastPrimaryIDFindMaxFlatProjectionFields][]byte
}

type fastPrimaryIDFindRawRequest struct {
	colBytes []byte
	dbBytes  []byte
	idValue  bson.RawValue
	proj     fastFlatProjection
}

func readBSONStringBytes(src []byte) ([]byte, bool) {
	if len(src) < 5 {
		return nil, false
	}
	l := int(int32(binary.LittleEndian.Uint32(src[:4])))
	if l < 1 || 4+l > len(src) || src[4+l-1] != 0x00 {
		return nil, false
	}
	return src[4 : 4+l-1], true
}

func parseFastFlatProjection(projDoc bsoncore.Document) (fastFlatProjection, bool) {
	length, rem, ok := bsoncore.ReadLength(projDoc)
	if !ok || length < 5 || int(length) != len(projDoc) {
		return fastFlatProjection{}, false
	}
	rem = rem[:int(length)-4]
	if len(rem) == 0 || rem[len(rem)-1] != 0x00 {
		return fastFlatProjection{}, false
	}
	rem = rem[:len(rem)-1]
	if len(rem) == 0 {
		return fastFlatProjection{present: false}, true
	}

	out := fastFlatProjection{
		present:   true,
		mode:      projectionNone,
		includeID: true,
	}
	idSpecified := false

	for len(rem) > 0 {
		elem, next, ok := bsoncore.ReadElement(rem)
		if !ok || len(elem) < 2 {
			return fastFlatProjection{}, false
		}
		nul := bytes.IndexByte(elem[1:], 0)
		if nul <= 0 {
			return fastFlatProjection{}, false
		}
		keyBytes := elem[1 : 1+nul]
		if keyBytes[0] == '$' || bytes.IndexByte(keyBytes, '.') >= 0 {
			return fastFlatProjection{}, false
		}
		valType := bsoncore.Type(elem[0])
		valBytes := elem[2+nul:]
		var include bool
		switch valType {
		case bsoncore.TypeBoolean:
			v, _, ok := bsoncore.ReadBoolean(valBytes)
			if !ok {
				return fastFlatProjection{}, false
			}
			include = v
		case bsoncore.TypeInt32:
			v, _, ok := bsoncore.ReadInt32(valBytes)
			if !ok {
				return fastFlatProjection{}, false
			}
			include = v != 0
		case bsoncore.TypeInt64:
			v, _, ok := bsoncore.ReadInt64(valBytes)
			if !ok {
				return fastFlatProjection{}, false
			}
			include = v != 0
		case bsoncore.TypeDouble:
			v, _, ok := bsoncore.ReadDouble(valBytes)
			if !ok {
				return fastFlatProjection{}, false
			}
			include = v != 0
		default:
			return fastFlatProjection{}, false
		}

		if nul == 3 && keyBytes[0] == '_' && keyBytes[1] == 'i' && keyBytes[2] == 'd' {
			out.includeID = include
			idSpecified = true
			rem = next
			continue
		}

		nextMode := projectionExclude
		if include {
			nextMode = projectionInclude
		}
		if out.mode != projectionNone && out.mode != nextMode {
			return fastFlatProjection{}, false
		}
		out.mode = nextMode
		if out.numFields >= fastPrimaryIDFindMaxFlatProjectionFields {
			return fastFlatProjection{}, false
		}
		out.fields[out.numFields] = keyBytes
		out.numFields++
		rem = next
	}

	if out.mode == projectionNone {
		if !idSpecified {
			out.present = false
			return out, true
		}
		if out.includeID {
			out.mode = projectionInclude
		} else {
			out.mode = projectionExclude
		}
	}
	return out, true
}

func projectFlatDocumentInto(dst, doc []byte, proj *fastFlatProjection) ([]byte, bool) {
	length, rem, ok := bsoncore.ReadLength(bsoncore.Document(doc))
	if !ok || length < 5 || int(length) != len(doc) {
		return dst, false
	}
	rem = rem[:int(length)-4]
	if len(rem) == 0 || rem[len(rem)-1] != 0x00 {
		return dst, false
	}
	rem = rem[:len(rem)-1]

	idx, out := bsoncore.AppendDocumentStart(dst)
	fields := proj.fields[:proj.numFields]
	for len(rem) > 0 {
		elem, next, ok := bsoncore.ReadElement(rem)
		if !ok || len(elem) < 2 {
			return dst, false
		}
		nul := bytes.IndexByte(elem[1:], 0)
		if nul < 0 {
			return dst, false
		}
		keyBytes := elem[1 : 1+nul]
		var keep bool
		if nul == 3 && keyBytes[0] == '_' && keyBytes[1] == 'i' && keyBytes[2] == 'd' {
			keep = proj.includeID
		} else {
			matched := false
			for _, f := range fields {
				if bytes.Equal(keyBytes, f) {
					matched = true
					break
				}
			}
			if proj.mode == projectionInclude {
				keep = matched
			} else {
				keep = !matched
			}
		}
		if keep {
			out = append(out, elem...)
		}
		rem = next
	}
	var err error
	out, err = bsoncore.AppendDocumentEnd(out, idx)
	if err != nil {
		return dst, false
	}
	return out, true
}

func parseFastPrimaryIDFindRaw(command wire.Document) (fastPrimaryIDFindRawRequest, bool) {
	length, rem, ok := bsoncore.ReadLength(bsoncore.Document(command))
	if !ok || length < 5 || int(length) != len(command) {
		return fastPrimaryIDFindRawRequest{}, false
	}
	rem = rem[:int(length)-4]
	if len(rem) == 0 || rem[len(rem)-1] != 0x00 {
		return fastPrimaryIDFindRawRequest{}, false
	}
	rem = rem[:len(rem)-1]

	var (
		colBytes       []byte
		dbBytes        []byte
		filterDoc      bsoncore.Document
		projDoc        bsoncore.Document
		hasFind        bool
		hasDB          bool
		hasFilter      bool
		hasProjection  bool
		hasLimit       bool
		hasBatch       bool
		hasSingleB     bool
		hasLSID        bool
		hasReadPref    bool
		hasClusterTime bool
		hasMaxTimeMS   bool
	)

	for len(rem) > 0 {
		elem, next, ok := bsoncore.ReadElement(rem)
		if !ok || len(elem) < 2 {
			return fastPrimaryIDFindRawRequest{}, false
		}
		nul := bytes.IndexByte(elem[1:], 0)
		if nul < 0 {
			return fastPrimaryIDFindRawRequest{}, false
		}
		keyBytes := elem[1 : 1+nul]
		valType := bsoncore.Type(elem[0])
		valBytes := elem[2+nul:]

		switch string(keyBytes) {
		case "find":
			if hasFind || valType != bsoncore.TypeString {
				return fastPrimaryIDFindRawRequest{}, false
			}
			b, ok := readBSONStringBytes(valBytes)
			if !ok || len(b) == 0 || bytes.IndexByte(b, 0) >= 0 {
				return fastPrimaryIDFindRawRequest{}, false
			}
			colBytes = b
			hasFind = true
		case "$db":
			if hasDB || valType != bsoncore.TypeString {
				return fastPrimaryIDFindRawRequest{}, false
			}
			b, ok := readBSONStringBytes(valBytes)
			if !ok || len(b) == 0 || bytes.IndexByte(b, '.') >= 0 || bytes.IndexByte(b, 0) >= 0 {
				return fastPrimaryIDFindRawRequest{}, false
			}
			dbBytes = b
			hasDB = true
		case "filter":
			if hasFilter || valType != bsoncore.TypeEmbeddedDocument {
				return fastPrimaryIDFindRawRequest{}, false
			}
			doc, _, ok := bsoncore.ReadDocument(valBytes)
			if !ok {
				return fastPrimaryIDFindRawRequest{}, false
			}
			filterDoc = doc
			hasFilter = true
		case "projection":
			if hasProjection || valType != bsoncore.TypeEmbeddedDocument {
				return fastPrimaryIDFindRawRequest{}, false
			}
			doc, _, ok := bsoncore.ReadDocument(valBytes)
			if !ok {
				return fastPrimaryIDFindRawRequest{}, false
			}
			projDoc = doc
			hasProjection = true
		case "limit":
			if hasLimit {
				return fastPrimaryIDFindRawRequest{}, false
			}
			switch valType {
			case bsoncore.TypeInt32:
				v, _, ok := bsoncore.ReadInt32(valBytes)
				if !ok || v < 0 {
					return fastPrimaryIDFindRawRequest{}, false
				}
			case bsoncore.TypeInt64:
				v, _, ok := bsoncore.ReadInt64(valBytes)
				if !ok || v < 0 || v > math.MaxInt32 {
					return fastPrimaryIDFindRawRequest{}, false
				}
			default:
				return fastPrimaryIDFindRawRequest{}, false
			}
			hasLimit = true
		case "batchSize":
			if hasBatch {
				return fastPrimaryIDFindRawRequest{}, false
			}
			switch valType {
			case bsoncore.TypeInt32:
				v, _, ok := bsoncore.ReadInt32(valBytes)
				if !ok || v < 1 {
					return fastPrimaryIDFindRawRequest{}, false
				}
			case bsoncore.TypeInt64:
				v, _, ok := bsoncore.ReadInt64(valBytes)
				if !ok || v < 1 || v > math.MaxInt32 {
					return fastPrimaryIDFindRawRequest{}, false
				}
			default:
				return fastPrimaryIDFindRawRequest{}, false
			}
			hasBatch = true
		case "singleBatch":
			if hasSingleB || valType != bsoncore.TypeBoolean {
				return fastPrimaryIDFindRawRequest{}, false
			}
			if _, _, ok := bsoncore.ReadBoolean(valBytes); !ok {
				return fastPrimaryIDFindRawRequest{}, false
			}
			hasSingleB = true
		case "lsid":
			if hasLSID || valType != bsoncore.TypeEmbeddedDocument {
				return fastPrimaryIDFindRawRequest{}, false
			}
			if _, _, ok := bsoncore.ReadDocument(valBytes); !ok {
				return fastPrimaryIDFindRawRequest{}, false
			}
			hasLSID = true
		case "$readPreference":
			if hasReadPref || valType != bsoncore.TypeEmbeddedDocument {
				return fastPrimaryIDFindRawRequest{}, false
			}
			if _, _, ok := bsoncore.ReadDocument(valBytes); !ok {
				return fastPrimaryIDFindRawRequest{}, false
			}
			hasReadPref = true
		case "$clusterTime":
			if hasClusterTime || valType != bsoncore.TypeEmbeddedDocument {
				return fastPrimaryIDFindRawRequest{}, false
			}
			if _, _, ok := bsoncore.ReadDocument(valBytes); !ok {
				return fastPrimaryIDFindRawRequest{}, false
			}
			hasClusterTime = true
		case "maxTimeMS":
			if hasMaxTimeMS {
				return fastPrimaryIDFindRawRequest{}, false
			}
			switch valType {
			case bsoncore.TypeInt32:
				v, _, ok := bsoncore.ReadInt32(valBytes)
				if !ok || v <= 0 {
					return fastPrimaryIDFindRawRequest{}, false
				}
			case bsoncore.TypeInt64:
				v, _, ok := bsoncore.ReadInt64(valBytes)
				if !ok || v <= 0 {
					return fastPrimaryIDFindRawRequest{}, false
				}
			default:
				return fastPrimaryIDFindRawRequest{}, false
			}
			hasMaxTimeMS = true
		default:
			return fastPrimaryIDFindRawRequest{}, false
		}
		rem = next
	}

	if !hasFind || !hasDB || !hasFilter {
		return fastPrimaryIDFindRawRequest{}, false
	}

	// Parse filterDoc for a single primary _id equality predicate.
	flen, frem, ok := bsoncore.ReadLength(filterDoc)
	if !ok || flen < 5 || int(flen) != len(filterDoc) {
		return fastPrimaryIDFindRawRequest{}, false
	}
	frem = frem[:int(flen)-4]
	if len(frem) == 0 || frem[len(frem)-1] != 0x00 {
		return fastPrimaryIDFindRawRequest{}, false
	}
	frem = frem[:len(frem)-1]
	if len(frem) == 0 {
		return fastPrimaryIDFindRawRequest{}, false
	}
	felem, fnext, ok := bsoncore.ReadElement(frem)
	if !ok || len(fnext) != 0 || len(felem) < 2 {
		return fastPrimaryIDFindRawRequest{}, false
	}
	fnul := bytes.IndexByte(felem[1:], 0)
	if fnul != 3 || felem[1] != '_' || felem[2] != 'i' || felem[3] != 'd' {
		return fastPrimaryIDFindRawRequest{}, false
	}
	valType := bson.Type(felem[0])
	switch valType {
	case bson.TypeString, bson.TypeObjectID, bson.TypeBoolean, bson.TypeBinary, bson.TypeDateTime, bson.TypeTimestamp:
	default:
		return fastPrimaryIDFindRawRequest{}, false
	}
	req := fastPrimaryIDFindRawRequest{
		colBytes: colBytes,
		dbBytes:  dbBytes,
		idValue: bson.RawValue{
			Type:  valType,
			Value: felem[5:],
		},
	}
	if hasProjection {
		proj, ok := parseFastFlatProjection(projDoc)
		if !ok {
			return fastPrimaryIDFindRawRequest{}, false
		}
		req.proj = proj
	}
	return req, true
}

// tryFastPrimaryIDFindMsgResponseInto serves primary _id equality find commands
// (both unprojected and simple flat-projected) directly into dst with zero
// per-call heap allocations on steady-state BSON hits and misses.
func (s *Server) tryFastPrimaryIDFindMsgResponseInto(ctx context.Context, dst []byte, command wire.Document, requestID, responseTo int32) ([]byte, bool, error) {
	if s == nil || s.Collections == nil || s.clusterRouteProviderConfigured() {
		return dst, false, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return dst, false, nil
	}
	req, ok := parseFastPrimaryIDFindRaw(command)
	if !ok {
		return dst, false, nil
	}

	var col *collections.Collection
	var ns string
	if need := len(req.dbBytes) + 1 + len(req.colBytes); need <= 128 {
		var nsBuf [128]byte
		n := copy(nsBuf[:], req.dbBytes)
		nsBuf[n] = '.'
		n += 1 + copy(nsBuf[n+1:], req.colBytes)
		if snap := s.collectionCacheSnap.Load(); snap != nil {
			if cached := (*snap)[string(nsBuf[:n])]; cached != nil {
				col = cached
				ns = cached.Name()
			}
		}
	}
	if col == nil {
		var err error
		ns, err = gatewayCollectionName(string(req.dbBytes), string(req.colBytes))
		if err != nil {
			return dst, false, nil
		}
		col, err = s.openCollectionCached(ns)
		if errors.Is(err, collections.ErrCollectionNotFound) {
			msg, encErr := appendSingleDocCursorMsgResponseInto(dst, requestID, responseTo, ns, nil, false, int(s.maxMessageLength()))
			return msg, true, encErr
		}
		if err != nil {
			return dst, false, nil
		}
	}

	scratch := fastPrimaryIDFindScratchPool.Get().(*fastPrimaryIDFindScratch)
	key, err := encodePrimaryKeyInto(scratch.keyBuf[:0], req.idValue)
	if cap(key) <= fastPrimaryFindDocBufMaxCap {
		scratch.keyBuf = key[:0]
	}
	if err != nil {
		fastPrimaryIDFindScratchPool.Put(scratch)
		return dst, false, nil
	}

	stored, format, found, err := col.GetIntoWithFormat(key, scratch.docBuf[:0])
	if cap(stored) <= fastPrimaryFindDocBufMaxCap {
		scratch.docBuf = stored[:0]
	}
	if err != nil {
		fastPrimaryIDFindScratchPool.Put(scratch)
		if errors.Is(err, collections.ErrCollectionNotFound) {
			msg, encErr := appendSingleDocCursorMsgResponseInto(dst, requestID, responseTo, ns, nil, false, int(s.maxMessageLength()))
			return msg, true, encErr
		}
		return dst, false, nil
	}
	if !found {
		fastPrimaryIDFindScratchPool.Put(scratch)
		msg, encErr := appendSingleDocCursorMsgResponseInto(dst, requestID, responseTo, ns, nil, false, int(s.maxMessageLength()))
		return msg, true, encErr
	}
	if format != collections.DocumentFormatBSON {
		fastPrimaryIDFindScratchPool.Put(scratch)
		return dst, false, nil
	}

	outDoc := stored
	if req.proj.present {
		projected, ok := projectFlatDocumentInto(scratch.projBuf[:0], stored, &req.proj)
		if cap(projected) <= fastPrimaryFindDocBufMaxCap {
			scratch.projBuf = projected[:0]
		}
		if !ok {
			fastPrimaryIDFindScratchPool.Put(scratch)
			return dst, false, nil
		}
		outDoc = projected
	}

	if findBatchOverheadBytes+findBatchDocumentBytes(wire.Document(outDoc), 0) > s.maxFindBatchBytes() {
		fastPrimaryIDFindScratchPool.Put(scratch)
		return dst, false, nil
	}

	msg, encErr := appendSingleDocCursorMsgResponseInto(dst, requestID, responseTo, ns, outDoc, true, int(s.maxMessageLength()))
	fastPrimaryIDFindScratchPool.Put(scratch)
	return msg, true, encErr
}

func (s *Server) findResponsePayload(ctx context.Context, command wire.Document, cursorOwner int64) (findResponsePayload, error) {
	if doc, rejected, err := rejectUnsupportedReadConcern(command); rejected {
		return findResponsePayload{document: doc}, err
	}
	if doc, rejected, err := rejectTransactionalCommand(command, "find"); rejected {
		return findResponsePayload{document: doc}, err
	}
	if provider, ok := s.clusterRoutedCRUDProvider(); ok {
		doc, err := s.clusterRoutedFindResponse(ctx, provider, command, cursorOwner)
		return findResponsePayload{document: doc}, err
	}
	if s.Collections == nil {
		doc, err := commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
		return findResponsePayload{document: doc}, err
	}
	collection, err := commandString(command, "find")
	if err != nil {
		doc, err := commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		return findResponsePayload{document: doc}, err
	}
	db, err := commandString(command, "$db")
	if err != nil {
		doc, err := commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		return findResponsePayload{document: doc}, err
	}
	name, err := gatewayCollectionName(db, collection)
	if err != nil {
		doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
		return findResponsePayload{document: doc}, err
	}
	filter, err := commandOptionalDocument(command, "filter")
	if err != nil {
		doc, err := commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		return findResponsePayload{document: doc}, err
	}
	plan, err := parseFindPlan(command, filter)
	if err != nil {
		doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
		return findResponsePayload{document: doc}, err
	}
	if err := s.preflightClusterFindRoute(ctx, db, collection, plan); err != nil {
		doc, err := mongoClusterRouteCommandError(err)
		return findResponsePayload{document: doc}, err
	}
	col, err := s.openCollectionCached(name)
	if errors.Is(err, collections.ErrCollectionNotFound) {
		if plan.hint.present {
			doc, err := commandError(commandCodeBadValue, "BadValue", "Mongo gateway find hint does not name an existing index")
			return findResponsePayload{document: doc}, err
		}
		doc, err := marshalCursorResponse(db, collection, bson.A{})
		return findResponsePayload{document: doc}, err
	}
	if err != nil {
		doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
		return findResponsePayload{document: doc}, err
	}
	batchSize, batchSizeSet, err := optionalInt32FieldWithPresence(command, "batchSize")
	if err != nil {
		doc, err := commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		return findResponsePayload{document: doc}, err
	}
	singleBatch, err := optionalBoolField(command, "singleBatch")
	if err != nil {
		doc, err := commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		return findResponsePayload{document: doc}, err
	}
	ns := name
	if !plan.hint.present && plan.projection.present {
		if payload, ok, err := s.findSimpleProjectedPrimaryEqualityPayloadFast(col, ns, plan, int(batchSize), batchSizeSet); ok || err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				doc, err := marshalCursorResponse(db, collection, bson.A{})
				return findResponsePayload{document: doc}, err
			}
			if err != nil {
				doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
				return findResponsePayload{document: doc}, err
			}
			return payload, nil
		}
	}
	if !plan.hint.present && !plan.projection.present {
		maxDocs := s.maxFindScanDocuments()
		isRangeCand := pureIndexedRangeLimitCandidate(plan, maxDocs)
		isEqCand := !isRangeCand && pureIndexedEqualityLimitCandidate(plan, maxDocs)
		isRegexCand := !isRangeCand && !isEqCand && pureIndexedRegexPrefixCandidate(plan, maxDocs)
		if isRangeCand || isEqCand || isRegexCand {
			var (
				fastIndexName string
				fastFormat    collections.DocumentFormat
				fastOpts      collections.IndexRangeOptions
				fastLimit     int
				fastMatched   bool
				fastEmpty     bool
			)
			inspected, inspectErr := col.InspectNativeMeta(func(meta *collections.CollectionMeta) error {
				if isRangeCand {
					idx, opts, limit, ok, empty, planErr := pureIndexedRangeLimitPlanMeta(meta, plan, maxDocs)
					if planErr != nil || !ok {
						return planErr
					}
					fastIndexName = idx.Name
					fastFormat = meta.Options.DocumentFormat
					fastOpts = opts
					fastLimit = limit
					fastEmpty = empty
					fastMatched = true
					return nil
				}
				if isRegexCand {
					idx, opts, limit, ok, planErr := pureIndexedRegexPrefixPlanMeta(meta, plan, maxDocs)
					if planErr != nil || !ok {
						return planErr
					}
					fastIndexName = idx.Name
					fastFormat = meta.Options.DocumentFormat
					fastOpts = opts
					fastLimit = limit
					fastMatched = true
					return nil
				}
				idx, opts, limit, ok, planErr := pureIndexedEqualityLimitPlanMeta(meta, plan, maxDocs)
				if planErr != nil || !ok {
					return planErr
				}
				fastIndexName = idx.Name
				fastFormat = meta.Options.DocumentFormat
				fastOpts = opts
				fastLimit = limit
				fastMatched = true
				return nil
			})
			if errors.Is(inspectErr, collections.ErrCollectionNotFound) {
				doc, err := marshalCursorResponse(db, collection, bson.A{})
				return findResponsePayload{document: doc}, err
			}
			if inspectErr != nil {
				doc, err := commandError(commandCodeBadValue, "BadValue", inspectErr.Error())
				return findResponsePayload{document: doc}, err
			}
			if inspected && fastMatched {
				normalizedBatchSize, err := normalizeBatchSize(int(batchSize), batchSizeSet, defaultCursorBatchSize)
				if err != nil {
					doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
					return findResponsePayload{document: doc}, err
				}
				if fastEmpty {
					return findResponsePayload{
						kind: findResponsePayloadRaw,
						raw:  rawCursorDocumentsResponse{ns: ns, cursorID: 0, batchKey: "firstBatch"},
					}, nil
				}
				if fastLimit > 0 && normalizedBatchSize >= fastLimit {
					fastOpts.Limit = fastLimit
					return findResponsePayload{
						kind: findResponsePayloadIndexedRange,
						indexedRange: indexedRangeCursorResponse{
							col:           col,
							format:        fastFormat,
							server:        s,
							ns:            ns,
							indexName:     fastIndexName,
							opts:          fastOpts,
							batchKey:      "firstBatch",
							maxBatchBytes: s.maxFindBatchBytes(),
							cursorOwner:   cursorOwner,
							singleBatch:   singleBatch,
						},
					}, nil
				}
				if isRegexCand && fastLimit == 0 && !singleBatch && normalizedBatchSize > 0 {
					fastOpts.Limit = candidateLimitWithOverflowSlot(maxDocs)
					return findResponsePayload{
						kind: findResponsePayloadIndexedRange,
						indexedRange: indexedRangeCursorResponse{
							col:           col,
							format:        fastFormat,
							server:        s,
							ns:            ns,
							indexName:     fastIndexName,
							opts:          fastOpts,
							batchKey:      "firstBatch",
							maxBatchBytes: s.maxFindBatchBytes(),
							maxBatchDocs:  normalizedBatchSize,
							maxScanDocs:   maxDocs,
							cursorOwner:   cursorOwner,
							singleBatch:   false,
						},
					}, nil
				}
			}
		}
	}
	view, err := col.OpenCollectionReadView()
	if errors.Is(err, collections.ErrCollectionNotFound) {
		if plan.hint.present {
			doc, err := commandError(commandCodeBadValue, "BadValue", "Mongo gateway find hint does not name an existing index")
			return findResponsePayload{document: doc}, err
		}
		doc, err := marshalCursorResponse(db, collection, bson.A{})
		return findResponsePayload{document: doc}, err
	}
	if err != nil {
		doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
		return findResponsePayload{document: doc}, err
	}
	defer func() { _ = view.Close() }()
	meta, err := view.Meta()
	if err != nil {
		doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
		return findResponsePayload{document: doc}, err
	}
	if !plan.hint.present {
		if payload, ok, err := s.findSimpleProjectedPrimaryEqualityPayload(col, meta, view, ns, plan, int(batchSize), batchSizeSet); ok || err != nil {
			if err != nil {
				doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
				return findResponsePayload{document: doc}, err
			}
			return payload, nil
		}
	}
	if !plan.projection.present && !plan.hint.present {
		idx, opts, limit, ok, empty, err := pureIndexedRangeLimitPlan(meta, plan, s.maxFindScanDocuments())
		if err != nil {
			doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
			return findResponsePayload{document: doc}, err
		}
		if ok {
			normalizedBatchSize, err := normalizeBatchSize(int(batchSize), batchSizeSet, defaultCursorBatchSize)
			if err != nil {
				doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
				return findResponsePayload{document: doc}, err
			}
			if empty {
				return findResponsePayload{
					kind: findResponsePayloadRaw,
					raw:  rawCursorDocumentsResponse{ns: ns, cursorID: 0, batchKey: "firstBatch"},
				}, nil
			}
			if normalizedBatchSize >= limit {
				opts.Limit = limit
				return findResponsePayload{
					kind: findResponsePayloadIndexedRange,
					indexedRange: indexedRangeCursorResponse{
						col:           col,
						format:        meta.Options.DocumentFormat,
						server:        s,
						ns:            ns,
						indexName:     idx.Name,
						opts:          opts,
						batchKey:      "firstBatch",
						maxBatchBytes: s.maxFindBatchBytes(),
						cursorOwner:   cursorOwner,
						singleBatch:   singleBatch,
					},
				}, nil
			}
		}
	}
	// The V2 compound path retains primary keys, not BSON documents. It is used
	// only when every predicate is encoded by the index and its order satisfies
	// the requested sort; all other shapes use the conservative executor below.
	if !singleBatch && compoundIDCursorEligible(meta, plan) {
		cursorIDBudget := s.maxCursorRetainedBytes() - findPlanCursorRetainedBytes(plan)
		if cursorIDBudget <= 0 {
			doc, err := commandError(commandCodeBadValue, "BadValue", fmt.Errorf("%w: Mongo gateway compound cursor plan exceeds retained-byte cap", errMongoFindScanCapExceeded).Error())
			return findResponsePayload{document: doc}, err
		}
		if ids, compound, ok, err := s.compoundIndexPlanIDsWithMeta(col, meta, plan, cursorIDBudget); ok || err != nil {
			if err != nil {
				doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
				return findResponsePayload{document: doc}, err
			}
			if compound.residualFilters == 0 && (plan.sort.field == "" || compound.sortSatisfied) && compoundPrefixCombinationCount(compound.prefixChoices) == 1 {
				if plan.skip > 0 {
					if int(plan.skip) >= len(ids) {
						ids = nil
					} else {
						ids = ids[plan.skip:]
					}
				}
				if plan.limit > 0 && int(plan.limit) < len(ids) {
					ids = ids[:plan.limit]
				}
				cursorID, firstBatch, err := s.openCompoundIDCursor(ns, col, ids, plan, int(batchSize), batchSizeSet, defaultCursorBatchSize, cursorOwner)
				if err != nil {
					doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
					return findResponsePayload{document: doc}, err
				}
				doc, err := marshalCursorResponseWithID(ns, cursorID, "firstBatch", firstBatch)
				return findResponsePayload{document: doc}, err
			}
		}
	}
	var results findResultSet
	if meta.Options.DocumentFormat == collections.DocumentFormatTemplateV1 {
		if fastResults, ok, fastErr := s.tryExecuteTemplateV1Find(col, meta, plan); ok || fastErr != nil {
			results, err = fastResults, fastErr
		} else {
			results, err = s.executeFindWithView(col, meta, view, plan)
		}
	} else {
		results, err = s.executeFindWithView(col, meta, view, plan)
	}
	if err != nil {
		doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
		return findResponsePayload{document: doc}, err
	}
	if singleBatch {
		normalizedBatchSize, err := normalizeBatchSize(int(batchSize), batchSizeSet, defaultCursorBatchSize)
		if err != nil {
			doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
			return findResponsePayload{document: doc}, err
		}
		if !results.projection.present {
			consumed, err := rawDocumentsBatchLimit(results.docs, normalizedBatchSize, s.maxFindBatchBytes())
			if err != nil {
				doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
				return findResponsePayload{document: doc}, err
			}
			return findResponsePayload{
				kind: findResponsePayloadRaw,
				raw:  rawCursorDocumentsResponse{ns: ns, cursorID: 0, batchKey: "firstBatch", batch: results.docs[:consumed]},
			}, nil
		}
		firstBatch, _, err := documentsBatchWithLimit(results.docs, results.projection, normalizedBatchSize, s.maxFindBatchBytes())
		if err != nil {
			doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
			return findResponsePayload{document: doc}, err
		}
		doc, err := marshalCursorResponseWithID(ns, 0, "firstBatch", firstBatch)
		return findResponsePayload{document: doc}, err
	}
	if !results.projection.present {
		normalizedBatchSize, err := normalizeBatchSize(int(batchSize), batchSizeSet, defaultCursorBatchSize)
		if err != nil {
			doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
			return findResponsePayload{document: doc}, err
		}
		if normalizedBatchSize >= len(results.docs) {
			consumed, err := rawDocumentsBatchLimit(results.docs, normalizedBatchSize, s.maxFindBatchBytes())
			if err != nil {
				doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
				return findResponsePayload{document: doc}, err
			}
			if consumed >= len(results.docs) {
				return findResponsePayload{
					kind: findResponsePayloadRaw,
					raw:  rawCursorDocumentsResponse{ns: ns, cursorID: 0, batchKey: "firstBatch", batch: results.docs},
				}, nil
			}
		}
	}
	cursorID, firstBatch, err := s.openCursor(ns, results.docs, results.projection, int(batchSize), batchSizeSet, defaultCursorBatchSize, cursorOwner)
	if err != nil {
		doc, err := commandError(commandCodeBadValue, "BadValue", err.Error())
		return findResponsePayload{document: doc}, err
	}
	doc, err := marshalCursorResponseWithID(ns, cursorID, "firstBatch", firstBatch)
	return findResponsePayload{document: doc}, err
}

func (s *Server) findSimpleProjectedPrimaryEqualityPayloadFast(col *collections.Collection, ns string, plan findPlan, batchSize int, batchSizeSet bool) (findResponsePayload, bool, error) {
	if !plan.projection.present {
		return findResponsePayload{}, false, nil
	}
	value, ok := simplePrimaryEqualityFindValue(plan)
	if !ok {
		return findResponsePayload{}, false, nil
	}
	normalizedBatchSize, err := normalizeBatchSize(batchSize, batchSizeSet, defaultCursorBatchSize)
	if err != nil {
		return findResponsePayload{}, true, err
	}
	if normalizedBatchSize < 1 {
		return findResponsePayload{}, false, nil
	}
	var keyStack [128]byte
	key, err := encodePrimaryKeyInto(keyStack[:0], value)
	if err != nil {
		return findResponsePayload{}, true, err
	}
	canPoolBuf := plan.projection.mode != projectionNone || plan.projection.idSpecified
	var (
		bufPtr *[]byte
		docBuf []byte
	)
	if canPoolBuf {
		bufPtr = fastPrimaryFindDocBufPool.Get().(*[]byte)
		docBuf = (*bufPtr)[:0]
	}
	stored, format, found, err := col.GetIntoWithFormat(key, docBuf)
	defer func() {
		if bufPtr != nil {
			if cap(stored) <= fastPrimaryFindDocBufMaxCap {
				*bufPtr = stored[:0]
				fastPrimaryFindDocBufPool.Put(bufPtr)
			}
			bufPtr = nil
		}
	}()
	if err != nil {
		return findResponsePayload{}, true, err
	}
	if !found || len(stored) == 0 {
		return findResponsePayload{
			kind: findResponsePayloadRaw,
			raw:  rawCursorDocumentsResponse{ns: ns, cursorID: 0, batchKey: "firstBatch"},
		}, true, nil
	}
	var doc wire.Document
	if format == collections.DocumentFormatBSON {
		doc = wire.Document(stored)
	} else {
		decoder, err := newFindDocumentDecoder(col, format)
		if err != nil {
			return findResponsePayload{}, true, err
		}
		defer func() { _ = decoder.Close() }()
		doc, err = decoder.decode(stored)
		if err != nil {
			return findResponsePayload{}, true, err
		}
	}
	projected, err := projectDocumentWithProjection(doc, plan.projection)
	if err != nil {
		return findResponsePayload{}, true, err
	}
	if bufPtr != nil && len(projected) > 0 && len(stored) > 0 && &projected[0] == &stored[0] {
		bufPtr = nil
	}
	docBytes := findBatchDocumentBytes(projected, 0)
	if findBatchOverheadBytes+docBytes > s.maxFindBatchBytes() {
		return findResponsePayload{}, true, fmt.Errorf("mongo gateway cursor document exceeds max batch bytes: docBytes=%d maxBatchBytes=%d", docBytes, s.maxFindBatchBytes())
	}
	return findResponsePayload{
		kind: findResponsePayloadRaw,
		raw:  rawCursorDocumentsResponse{ns: ns, cursorID: 0, batchKey: "firstBatch", batch: []wire.Document{projected}},
	}, true, nil
}

func (s *Server) findSimpleProjectedPrimaryEqualityPayload(col *collections.Collection, meta collections.CollectionMeta, view *collections.CollectionReadView, ns string, plan findPlan, batchSize int, batchSizeSet bool) (findResponsePayload, bool, error) {
	if !plan.projection.present {
		return findResponsePayload{}, false, nil
	}
	value, ok := simplePrimaryEqualityFindValue(plan)
	if !ok {
		return findResponsePayload{}, false, nil
	}
	normalizedBatchSize, err := normalizeBatchSize(batchSize, batchSizeSet, defaultCursorBatchSize)
	if err != nil {
		return findResponsePayload{}, true, err
	}
	if normalizedBatchSize < 1 {
		return findResponsePayload{}, false, nil
	}
	key, err := encodePrimaryKey(value)
	if err != nil {
		return findResponsePayload{}, true, err
	}
	var stored []byte
	if view != nil {
		var keyBuf [1][]byte
		keyBuf[0] = key
		resp, err := view.FetchDocumentsByID(keyBuf[:], collections.DocumentFetchOptions{})
		if err != nil {
			return findResponsePayload{}, true, err
		}
		if len(resp.Results) == 1 && resp.Results[0].Found {
			stored = resp.Results[0].Document
		}
	} else {
		stored, err = col.Get(key)
		if err != nil {
			return findResponsePayload{}, true, err
		}
	}
	if len(stored) == 0 {
		return findResponsePayload{
			kind: findResponsePayloadRaw,
			raw:  rawCursorDocumentsResponse{ns: ns, cursorID: 0, batchKey: "firstBatch"},
		}, true, nil
	}
	decoder, err := newFindDocumentDecoder(col, meta.Options.DocumentFormat)
	if err != nil {
		return findResponsePayload{}, true, err
	}
	defer func() { _ = decoder.Close() }()
	doc, err := decoder.decode(stored)
	if err != nil {
		return findResponsePayload{}, true, err
	}
	projected, err := projectDocumentWithProjection(doc, plan.projection)
	if err != nil {
		return findResponsePayload{}, true, err
	}
	docBytes := findBatchDocumentBytes(projected, 0)
	if findBatchOverheadBytes+docBytes > s.maxFindBatchBytes() {
		return findResponsePayload{}, true, fmt.Errorf("mongo gateway cursor document exceeds max batch bytes: docBytes=%d maxBatchBytes=%d", docBytes, s.maxFindBatchBytes())
	}
	return findResponsePayload{
		kind: findResponsePayloadRaw,
		raw:  rawCursorDocumentsResponse{ns: ns, cursorID: 0, batchKey: "firstBatch", batch: []wire.Document{projected}},
	}, true, nil
}

func (s *Server) updateResponse(ctx context.Context, command wire.Document, sequences []wire.DocumentSequence) (wire.Document, error) {
	return s.updateResponseWithJournal(ctx, command, sequences, nil)
}

func (s *Server) updateResponseWithJournal(ctx context.Context, command wire.Document, sequences []wire.DocumentSequence, journal *standaloneOperationJournalOutcome) (wire.Document, error) {
	if provider, ok := s.clusterRoutedCRUDProvider(); ok {
		return s.clusterRoutedUpdateResponse(ctx, provider, command, sequences)
	}
	if s.clusterSubmitterConfigured() {
		return s.clusterUpdateResponse(ctx, command, sequences)
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	var (
		collection      string
		db              string
		collectionBytes []byte
		dbBytes         []byte
		updates         []wire.Document
		ordered         = true
		hasMaxTime      bool
		fastParsed      bool
		singleSeq       [1]wire.Document
		updatesArrVal   bson.RawValue
	)
	if contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: command}); ok {
		var (
			hasUpdate, hasDB, hasUpdatesField, hasOrdered, hasTxn bool
			scanOK                                                = true
		)
		for len(contents) != 0 {
			elem, next, elemOK := bsoncore.ReadElement(contents)
			if !elemOK {
				scanOK = false
				break
			}
			kb := elem.KeyBytes()
			switch string(kb) {
			case "startTransaction", "autocommit", "txnNumber":
				hasTxn = true
			case "update":
				if !hasUpdate {
					if v, vOK := rawBSONStringBytes(elem.Value()); vOK && len(v) != 0 {
						collectionBytes = v
						hasUpdate = true
					} else {
						scanOK = false
					}
				}
			case "$db":
				if !hasDB {
					if v, vOK := rawBSONStringBytes(elem.Value()); vOK && len(v) != 0 {
						dbBytes = v
						hasDB = true
					} else {
						scanOK = false
					}
				}
			case "updates":
				if !hasUpdatesField {
					hasUpdatesField = true
					v := elem.Value()
					updatesArrVal = bson.RawValue{Type: bson.Type(v.Type), Value: v.Data}
				} else {
					scanOK = false
				}
			case "ordered":
				if !hasOrdered {
					if b, bOK := elem.Value().BooleanOK(); bOK {
						ordered = b
						hasOrdered = true
					} else {
						scanOK = false
					}
				}
			case "maxTimeMS":
				hasMaxTime = true
			}
			if !scanOK {
				break
			}
			contents = next
		}
		if scanOK && !hasTxn && hasUpdate && hasDB {
			if !hasUpdatesField && len(sequences) == 1 && sequences[0].Identifier == "updates" && len(sequences[0].Documents) > 0 {
				if len(sequences[0].Documents) == 1 {
					singleSeq[0] = sequences[0].Documents[0]
					updates = singleSeq[:]
				} else {
					updates = sequences[0].Documents
				}
				fastParsed = true
			} else if hasUpdatesField && len(sequences) == 0 && updatesArrVal.Type == bson.TypeArray {
				if arrContents, arrOK := rawBSONContainerContents(updatesArrVal); arrOK && len(arrContents) != 0 {
					elem, next, elemOK := bsoncore.ReadElement(arrContents)
					if elemOK && len(next) == 0 {
						if rawVal, valErr := elem.ValueErr(); valErr == nil {
							if elemDoc, docOK := (bson.RawValue{Type: bson.Type(rawVal.Type), Value: rawVal.Data}).DocumentOK(); docOK {
								singleSeq[0] = wire.Document(elemDoc)
								updates = singleSeq[:]
								fastParsed = true
							}
						}
					}
				}
			}
		}
	}
	if !fastParsed {
		if doc, rejected, err := rejectTransactionalCommand(command, "update"); rejected {
			return doc, err
		}
		var err error
		collection, err = commandString(command, "update")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		db, err = commandString(command, "$db")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		updates, err = commandDocuments(command, sequences, "updates")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		ordered, _, err = mongoCommandOrdered(command)
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		hasMaxTime = true
	}
	var (
		name string
		err  error
	)
	if fastParsed {
		name, err = s.resolveGatewayCollectionNameBytes(dbBytes, collectionBytes)
	} else {
		name, err = gatewayCollectionName(db, collection)
	}
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if len(updates) > defaultMaxWriteBatchSize {
		return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway update exceeds maxWriteBatchSize %d", defaultMaxWriteBatchSize))
	}
	// The complete BSON command (including this array) has already passed the
	// OP_MSG MaxMessageLength check before dispatch; this count cap separately
	// bounds result/error entries and per-spec bookkeeping.
	// Parse the entire command before opening/creating a collection or applying a
	// mutation.  This is deliberately stricter than the legacy streaming parser:
	// malformed later specifications never leave a partial command behind.
	var (
		parsed  []mongoUpdateItem
		budget  *mongoWriteBudget
		scratch *mongoSingleUpdateScratch
	)
	if len(updates) == 1 {
		scratch = getMongoSingleUpdateScratch()
		defer putMongoSingleUpdateScratch(scratch)
		parsed = scratch.parsed[:1]
		budget = &scratch.budget
		if hasMaxTime {
			if err = s.initMongoWriteBudgetForCommand(budget, ctx, command); err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
		} else {
			s.initMongoWriteBudget(budget)
			if ctx != nil {
				if deadline, ok := ctx.Deadline(); ok && deadline.Before(budget.deadline) {
					budget.deadline = deadline
				}
			}
		}
		item, parseErr := parseMongoUpdateItemInto(0, updates[0], scratch.keyBuf[:0], scratch.fieldsBuf[:0])
		if parseErr != nil {
			return mongoUpdateParseCommandError(parseErr)
		}
		item.selector = s
		item.budget = budget
		parsed[0] = item
	} else {
		if len(updates) > 0 {
			parsed = make([]mongoUpdateItem, len(updates))
		}
		if hasMaxTime {
			budget, err = s.newMongoWriteBudgetForCommand(ctx, command)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
		} else {
			budget = s.newMongoWriteBudget()
			if ctx != nil {
				if deadline, ok := ctx.Deadline(); ok && deadline.Before(budget.deadline) {
					budget.deadline = deadline
				}
			}
		}
		for i, update := range updates {
			item, parseErr := parseMongoUpdateItem(i, update)
			if parseErr != nil {
				return mongoUpdateParseCommandError(parseErr)
			}
			item.selector = s
			item.budget = budget
			parsed[i] = item
		}
	}
	s.applyRetryableWriteResponseBudget(budget, command)
	if err := budget.ensureMinimumResponse(); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}

	col, err := s.openCollectionForMutation(name)
	missingCollection := errors.Is(err, collections.ErrCollectionNotFound)
	if err != nil && !missingCollection {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	var releaseColdCollection func()
	defer func() {
		if releaseColdCollection != nil {
			releaseColdCollection()
		}
	}()
	if missingCollection {
		hasUpsert := false
		for _, item := range parsed {
			hasUpsert = hasUpsert || item.upsert
		}
		if !hasUpsert {
			return marshalUpdateResponse(0, 0, nil)
		}
		// Ordered missing-collection upserts retain the established preflight
		// rejection contract. Unordered commands instead validate every actual
		// candidate in the preview below so an indexed runtime error can continue
		// to a later valid upsert without creating an empty collection.
		if ordered {
			if err := s.validateMongoMissingCollectionFirstUpsert(parsed); err != nil {
				return mongoUpdateWriteCommandError(err)
			}
		}
		// A successful first upsert creates this collection. Preview response
		// admission before opening the catalog: otherwise a response-budget
		// rejection would leave an empty collection behind. For unordered writes,
		// an oversized earlier upsert must not hide a later admissible upsert; the
		// normal command loop records the same indexed errors after the collection
		// is opened. The preview never consumes the real budget.
		createIndex, create, writeErrors, err := s.mongoMissingCollectionFirstUpsertResponseAdmission(parsed, budget, ordered)
		if err != nil {
			return nil, err
		}
		if !create {
			return marshalUpdateResponseWithWriteErrors(0, 0, nil, writeErrors)
		}
		if s.mongoWriteBeforeFirstCreateHook != nil {
			s.mongoWriteBeforeFirstCreateHook(budget)
		}
		if err := budget.checkDeadline(); err != nil {
			return mongoUpdatePreMutationWriteErrorsResponse(budget, writeErrors, createIndex, err)
		}
		col, releaseColdCollection, err = s.openOrCreateCollectionForFirstWrite(name)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
	}
	// Resolve single-op existing-collection routing capabilities once under a
	// single metadata view so coalescing, BSON-set dispatch, and optional
	// journal sharing avoid repeated WithMetaView COW cut pins. Concurrent DDL
	// remains authoritative because batched and collection mutations recheck
	// live schema under the exact publication cut.
	if !missingCollection && len(parsed) == 1 && !parsed[0].multi && parsed[0].exactID && !parsed[0].upsert {
		var (
			isBSON   bool
			canBatch bool
		)
		if scratch != nil {
			scratch.isBSON = false
			scratch.canBatch = false
			col.WithMetaView(scratch.metaFn)
			isBSON = scratch.isBSON
			canBatch = scratch.canBatch
		} else {
			col.WithMetaView(func(meta *collections.CollectionMeta) {
				isBSON = meta.Options.DocumentFormat == collections.DocumentFormatBSON
				canBatch = mongoUpdateCanUseBatchMetaPtr(meta, parsed[0])
			})
		}
		canBSONSet := isBSON && parsed[0].bsonSetFieldsOK && !mongoUpdateItemNeedsNestingValidation(parsed[0])
		parsed[0].metaCapabilitiesSet = true
		parsed[0].canUseBatchCached = canBatch
		parsed[0].canUseBSONSetCached = canBSONSet
		// Only one existing-collection exact-ID structured set can cover the whole
		// RPC. Multi-spec/DDL/upsert/selector routes keep their fresh final fence.
		if journal != nil && canBSONSet && canBatch {
			budget.journal = journal
		}
	}
	return s.runMongoUpdateCommand(name, col, parsed, ordered)
}

type mongoSingleUpdateScratch struct {
	parsed    [1]mongoUpdateItem
	budget    mongoWriteBudget
	keyBuf    [64]byte
	fieldsBuf [8]collections.BSONSetField
	isBSON    bool
	canBatch  bool
	metaFn    func(*collections.CollectionMeta)
}

var mongoSingleUpdateScratchPool = sync.Pool{
	New: func() any {
		s := new(mongoSingleUpdateScratch)
		s.metaFn = func(meta *collections.CollectionMeta) {
			s.isBSON = meta.Options.DocumentFormat == collections.DocumentFormatBSON
			s.canBatch = mongoUpdateCanUseBatchMetaPtr(meta, s.parsed[0])
		}
		return s
	},
}

func getMongoSingleUpdateScratch() *mongoSingleUpdateScratch {
	return mongoSingleUpdateScratchPool.Get().(*mongoSingleUpdateScratch)
}

func putMongoSingleUpdateScratch(s *mongoSingleUpdateScratch) {
	if s == nil {
		return
	}
	s.parsed[0] = mongoUpdateItem{}
	s.budget = mongoWriteBudget{}
	clear(s.fieldsBuf[:])
	s.isBSON = false
	s.canBatch = false
	mongoSingleUpdateScratchPool.Put(s)
}

type mongoUpdateItem struct {
	index                 int
	key                   []byte
	updateDoc             wire.Document
	setFields             map[string]struct{}
	bsonSetFields         []collections.BSONSetField
	bsonSetSpec           collections.BSONSetUpdateSpec
	setFieldsOK           bool
	bsonSetFieldsOK       bool
	bsonSetNestingChecked bool
	bsonSetNeedsNesting   bool
	metaCapabilitiesSet   bool
	canUseBatchCached     bool
	canUseBSONSetCached   bool
	pureSet               bool
	mutation              mongoMutation
	upsert                bool
	multi                 bool
	id                    bson.RawValue
	plan                  findPlan
	elemMatchPreds        []positionalElemMatchPredicate
	exactID               bool
	selector              *Server
	budget                *mongoWriteBudget
}

// mongoWriteBudget is local to one command. It prevents a batch of otherwise
// bounded filter specifications from multiplying the configured scan budget.
type mongoWriteBudget struct {
	// Written by the synchronous producer before the existing done-channel send.
	// Nil for ordinary requests; result channels and queued items stay unchanged.
	journal                   *standaloneOperationJournalOutcome
	examinedRemaining         int
	targetsRemaining          int
	retainedKeyBytesRemaining int
	errorsRemaining           int
	deadline                  time.Time
	responseBytesRemaining    int
	minimumResponseFits       bool
	// beforeUpsertInsertHook is test-only coordination between successful
	// response admission and the non-interruptible document publication.
	beforeUpsertInsertHook func()
	// beforeNativeUpdateBatchHook is test-only coordination after native batch
	// planning/materialization and immediately before its atomic publication.
	beforeNativeUpdateBatchHook func()
	// beforeInsertChunkHook is test-only coordination immediately before a
	// capacity-chunked BSON insert reserves targets for its next sub-batch.
	beforeInsertChunkHook func(offset, chunkLen int)
	// insertBatchValidatedBSONHook is test-only coordination replacing
	// col.InsertBatchValidatedBSON for deterministic chunk error-handling tests.
	insertBatchValidatedBSONHook func(ids, stored [][]byte) error
}

const (
	mongoWriteCommandMaxDuration         = 5 * time.Second
	mongoWriteCommandMaxRetainedKeyBytes = 16 << 20
	mongoWriteCommandMaxErrorEntries     = 10_000
	mongoWriteErrorMessageMaxRunes       = 128
	// A write error has a bounded 128-rune message (at most 512 UTF-8 bytes)
	// plus BSON element framing. Reserve a deliberately conservative amount so
	// a command never executes more errors than its advertised OP_MSG response
	// can carry.
	mongoWriteErrorResponseReserveBytes = 1024
	mongoWriteResponseMinimumBytes      = 128
)

func newMongoWriteBudget(limit int) *mongoWriteBudget {
	return &mongoWriteBudget{examinedRemaining: limit, targetsRemaining: limit, retainedKeyBytesRemaining: mongoWriteCommandMaxRetainedKeyBytes, errorsRemaining: mongoWriteCommandMaxErrorEntries - 1, responseBytesRemaining: int(wire.DefaultMaxMessageLength) - mongoWriteResponseMinimumBytes - mongoWriteErrorResponseReserveBytes, minimumResponseFits: true, deadline: time.Now().Add(mongoWriteCommandMaxDuration)}
}

func (s *Server) initMongoWriteBudget(budget *mongoWriteBudget) {
	limit := s.maxFindScanDocuments()
	*budget = mongoWriteBudget{
		examinedRemaining:         limit,
		targetsRemaining:          s.maxMongoWriteTargets(),
		retainedKeyBytesRemaining: mongoWriteCommandMaxRetainedKeyBytes,
		errorsRemaining:           mongoWriteCommandMaxErrorEntries - 1,
		deadline:                  time.Now().Add(mongoWriteCommandMaxDuration),
	}
	if s != nil && s.mongoWriteRetainedKeyBytesLimit > 0 {
		budget.retainedKeyBytesRemaining = s.mongoWriteRetainedKeyBytesLimit
	}
	budget.minimumResponseFits = int(s.maxMessageLength()) >= mongoWriteResponseMinimumBytes+mongoWriteErrorResponseReserveBytes
	budget.responseBytesRemaining = int(s.maxMessageLength()) - mongoWriteResponseMinimumBytes - mongoWriteErrorResponseReserveBytes
	if budget.responseBytesRemaining < 0 {
		budget.responseBytesRemaining = 0
	}
}

func (s *Server) applyRetryableWriteResponseBudget(budget *mongoWriteBudget, command wire.Document) {
	if budget == nil || s.clusterSubmitterConfigured() {
		return
	}
	if _, ok := extractRetryWriteKey(command); !ok {
		return
	}
	// Cap retryable write response bytes to the maximum reply size retained by
	// retryWriteCache.Complete so an upsert cannot publish a side effect whose
	// reply would later be discarded and re-executed on retry.
	retryMaxMsg := wire.HeaderLen + 4 + 1 + retryWriteCacheMaxReplyBytes
	if retryMaxMsg < int(s.maxMessageLength()) {
		budget.minimumResponseFits = retryMaxMsg >= mongoWriteResponseMinimumBytes+mongoWriteErrorResponseReserveBytes
		budget.responseBytesRemaining = retryMaxMsg - mongoWriteResponseMinimumBytes - mongoWriteErrorResponseReserveBytes
		if budget.responseBytesRemaining < 0 {
			budget.responseBytesRemaining = 0
		}
	}
}

func (s *Server) initMongoWriteBudgetForCommand(budget *mongoWriteBudget, ctx context.Context, command wire.Document) error {
	s.initMongoWriteBudget(budget)
	s.applyRetryableWriteResponseBudget(budget, command)
	maxTimeMS, present, err := optionalPositiveIntFieldWithPresence(command, "maxTimeMS")
	if err != nil {
		return err
	}
	if present {
		deadline := time.Now().Add(time.Duration(maxTimeMS) * time.Millisecond)
		if deadline.Before(budget.deadline) {
			budget.deadline = deadline
		}
	}
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok && deadline.Before(budget.deadline) {
			budget.deadline = deadline
		}
	}
	return nil
}

func (s *Server) newMongoWriteBudget() *mongoWriteBudget {
	budget := new(mongoWriteBudget)
	s.initMongoWriteBudget(budget)
	return budget
}

// newMongoWriteBudgetForCommand applies the gateway ceiling together with a
// valid client maxTimeMS and any caller context deadline.  Atomic collection
// calls remain non-interruptible granules, but every selector and mutation
// boundary observes this shared deadline before it enters the granule.
func (s *Server) newMongoWriteBudgetForCommand(ctx context.Context, command wire.Document) (*mongoWriteBudget, error) {
	budget := new(mongoWriteBudget)
	if err := s.initMongoWriteBudgetForCommand(budget, ctx, command); err != nil {
		return nil, err
	}
	return budget, nil
}

func (s *Server) maxMongoWriteTargets() int {
	if s != nil && s.mongoWriteTargetLimit > 0 {
		return s.mongoWriteTargetLimit
	}
	return defaultMaxWriteBatchSize
}
func (b *mongoWriteBudget) charge() error {
	if b == nil {
		return nil
	}
	if time.Now().After(b.deadline) {
		return errors.New("Mongo gateway multi-write command exceeded its execution-time budget")
	}
	if b.examinedRemaining <= 0 {
		return errors.New("Mongo gateway multi-write command exceeded its shared document-work budget")
	}
	b.examinedRemaining--
	return nil
}

func (b *mongoWriteBudget) reserveTarget() error {
	if b == nil {
		return nil
	}
	if time.Now().After(b.deadline) {
		return errors.New("Mongo gateway multi-write command exceeded its execution-time budget")
	}
	if b.targetsRemaining <= 0 {
		return errors.New("Mongo gateway multi-write command exceeded its retained-target budget")
	}
	b.targetsRemaining--
	return nil
}

// reserveTargetKey admits a key retained between the natural-order scan and
// its later conditional mutation.  Counting targets alone is not enough: BSON
// _id values can be large, so the retained key bytes have their own command
// ceiling.
func (b *mongoWriteBudget) reserveTargetKey(keyBytes int) error {
	if b == nil {
		return nil
	}
	if keyBytes < 0 {
		return errors.New("Mongo gateway multi-write command has an invalid retained key size")
	}
	if time.Now().After(b.deadline) {
		return errors.New("Mongo gateway multi-write command exceeded its execution-time budget")
	}
	if b.targetsRemaining <= 0 {
		return errors.New("Mongo gateway multi-write command exceeded its retained-target budget")
	}
	if b.retainedKeyBytesRemaining < keyBytes {
		return errors.New("Mongo gateway multi-write command exceeded its retained-key byte budget")
	}
	b.targetsRemaining--
	b.retainedKeyBytesRemaining -= keyBytes
	return nil
}

// reserveTargets reserves an entire non-interruptible mutation granule.  It
// deliberately checks capacity before decrementing so an over-cap native batch
// is rejected without consuming budget or applying any prefix.
func (b *mongoWriteBudget) reserveTargets(count int) error {
	if b == nil || count == 0 {
		return nil
	}
	if count < 0 {
		return errors.New("Mongo gateway multi-write command has an invalid target reservation")
	}
	if time.Now().After(b.deadline) {
		return errors.New("Mongo gateway multi-write command exceeded its execution-time budget")
	}
	if b.targetsRemaining < count {
		return errors.New("Mongo gateway multi-write command exceeded its retained-target budget")
	}
	b.targetsRemaining -= count
	return nil
}

func (b *mongoWriteBudget) refundTargets(count int) {
	if b != nil && count > 0 {
		b.targetsRemaining += count
	}
}

func (b *mongoWriteBudget) refundTargetKey(keyBytes int) {
	if b == nil {
		return
	}
	b.targetsRemaining++
	if keyBytes > 0 {
		b.retainedKeyBytesRemaining += keyBytes
	}
}

func (b *mongoWriteBudget) reserveError() error {
	if b == nil {
		return nil
	}
	if b.errorsRemaining <= 0 {
		return errors.New("Mongo gateway multi-write command exceeded its write-error budget")
	}
	if b.responseBytesRemaining < mongoWriteErrorResponseReserveBytes {
		return errors.New("Mongo gateway multi-write command exceeded its write-error response budget")
	}
	b.errorsRemaining--
	b.responseBytesRemaining -= mongoWriteErrorResponseReserveBytes
	return nil
}

// reserveUpsertResponse admits the exact BSON entry that a successful upsert
// adds to the command response.  It runs before Insert: unlike write errors,
// an upsert is a successful side effect and cannot honestly be discarded after
// publication merely because the response envelope has filled up.
func (b *mongoWriteBudget) reserveUpsertResponse(item mongoUpdateUpserted) (int, error) {
	if b == nil {
		return 0, nil
	}
	bytes, err := b.upsertResponseBytesAvailable(item)
	if err != nil {
		return 0, err
	}
	b.responseBytesRemaining -= bytes
	return bytes, nil
}

// upsertResponseBytesAvailable checks the exact successful-upsert response
// entry without consuming it. Missing-collection writes use this before
// opening the catalog; the side-effecting insert still reserves the same
// amount immediately before publication.
func (b *mongoWriteBudget) upsertResponseBytesAvailable(item mongoUpdateUpserted) (int, error) {
	if b == nil {
		return 0, nil
	}
	bytes, err := mongoUpdateUpsertResponseBytes(item)
	if err != nil {
		return 0, err
	}
	if b.responseBytesRemaining < bytes {
		return 0, errors.New("Mongo gateway multi-write command exceeded its upsert response budget")
	}
	return bytes, nil
}

func mongoUpdateUpsertResponseBytes(item mongoUpdateUpserted) (int, error) {
	entry, err := bson.Marshal(bson.D{{Key: "index", Value: int32(item.index)}, {Key: "_id", Value: item.id}})
	if err != nil {
		return 0, fmt.Errorf("Mongo gateway cannot size upsert response entry: %w", err)
	}
	// Account for the array element type/key and the upserted field/array
	// framing. The fixed allowance deliberately exceeds the decimal array-key
	// and BSON container overhead at the supported write batch size.
	const responseFramingReserve = 64
	return len(entry) + responseFramingReserve, nil
}

func (b *mongoWriteBudget) refundResponseBytes(bytes int) {
	if b != nil && bytes > 0 {
		b.responseBytesRemaining += bytes
	}
}

// reserveTerminalError consumes the response slot held back by
// ensureMinimumResponse. It is used only when execution has already stopped:
// the final indexed error must remain observable even at the minimum accepted
// response envelope.
func (b *mongoWriteBudget) reserveTerminalError() error {
	if b == nil {
		return nil
	}
	if !b.minimumResponseFits {
		return errors.New("Mongo gateway maxMessageSizeBytes is too small for a multi-write response")
	}
	if b.errorsRemaining < 0 {
		return errors.New("Mongo gateway multi-write command terminal write-error slot is already consumed")
	}
	b.errorsRemaining = -1
	return nil
}

func (b *mongoWriteBudget) ensureMinimumResponse() error {
	if b != nil && !b.minimumResponseFits {
		return errors.New("Mongo gateway maxMessageSizeBytes is too small for a multi-write response")
	}
	return nil
}

func (b *mongoWriteBudget) checkDeadline() error {
	if b != nil && time.Now().After(b.deadline) {
		return errors.New("Mongo gateway multi-write command exceeded its execution-time budget")
	}
	return nil
}

type mongoWriteError struct {
	index int
	err   error
}

func mongoCommandOrdered(command wire.Document) (bool, bool, error) {
	value := bson.Raw(command).Lookup("ordered")
	if value.IsZero() {
		return true, false, nil
	}
	ordered, ok := value.BooleanOK()
	if !ok {
		return false, true, errors.New("Mongo command field \"ordered\" must be a boolean")
	}
	return ordered, true, nil
}

// runMongoUpdateCommand has intentionally per-document atomicity only. A
// multi-write command is not a transaction: ordered commands stop on the first
// write error, while unordered commands continue and retain original indices.
func (s *Server) runMongoUpdateCommand(name string, col *collections.Collection, updates []mongoUpdateItem, ordered bool) (wire.Document, error) {
	// Restore the command-local native batch only for BSON $set exact-id
	// updates. This subset cannot hit a secondary-unique runtime conflict and
	// has already completed all state-independent validation, so the atomic
	// collection result preserves the command's per-item counts. All other
	// shapes retain the indexed-error sequential path below.
	batchable := len(updates) > 1 && mongoUpdateItemsCanUseBatch(col, updates)
	if batchable {
		seen := make(map[string]struct{}, len(updates))
		for _, update := range updates {
			if _, duplicate := seen[string(update.key)]; duplicate {
				batchable = false
				break
			}
			seen[string(update.key)] = struct{}{}
		}
	}
	if batchable {
		budget := updates[0].budget
		if err := budget.reserveTargets(len(updates)); err == nil {
			results, batched, batchErr := runMongoUpdateBatchResults(col, updates)
			if batchErr != nil {
				if errors.Is(batchErr, collections.ErrCommitAmbiguous) {
					return mongoCommitAmbiguousCommandError(batchErr)
				}
				// UpdateBatchItemError and other planner failures are known to have
				// occurred before publication. Fall back to the indexed sequential
				// path so unordered commands can continue at later original indices.
				batched = false
			}
			if batched {
				var matched, modified int32
				for _, result := range results {
					matched += boolToInt32(result.Matched)
					modified += boolToInt32(result.Modified)
				}
				return marshalUpdateResponseWithWriteErrors(matched, modified, nil, nil)
			}
			budget.refundTargets(len(updates))
		}
	}
	var matched, modified int32
	upserted := make([]mongoUpdateUpserted, 0)
	writeErrors := make([]mongoWriteError, 0)
	for _, update := range updates {
		matchedOne, modifiedOne, inserted, err := s.runMongoUpdateItem(name, col, update)
		if err != nil {
			if errors.Is(err, collections.ErrCommitAmbiguous) {
				return mongoCommitAmbiguousCommandError(err)
			}
			matched += matchedOne
			modified += modifiedOne
			if reserveErr := update.budget.reserveError(); reserveErr != nil {
				if terminalErr := update.budget.reserveTerminalError(); terminalErr != nil {
					return nil, terminalErr
				}
				writeErrors = append(writeErrors, mongoWriteError{index: update.index, err: reserveErr})
				return marshalUpdateResponseWithWriteErrors(matched, modified, upserted, writeErrors)
			}
			writeErrors = append(writeErrors, mongoWriteError{index: update.index, err: err})
			if ordered {
				break
			}
			continue
		}
		matched += matchedOne
		modified += modifiedOne
		if inserted {
			upserted = append(upserted, mongoUpdateUpserted{index: update.index, id: update.id})
		}
	}
	return marshalUpdateResponseWithWriteErrors(matched, modified, upserted, writeErrors)
}

func (s *Server) runMongoUpdateItem(name string, col *collections.Collection, update mongoUpdateItem) (int32, int32, bool, error) {
	if len(update.elemMatchPreds) > 0 {
		if update.multi {
			return s.runPositionalElemMatchUpdateMany(col, update)
		}
		matched, modified, err := s.runPositionalElemMatchUpdateOne(col, update)
		return boolToInt32(matched), boolToInt32(modified), false, err
	}
	if update.exactID {
		if err := update.budget.reserveTarget(); err != nil {
			return 0, 0, false, err
		}
	}
	if !update.multi {
		if !update.upsert {
			matched, modified, err := s.runMongoUpdateCoalesced(name, col, update)
			return boolToInt32(matched), boolToInt32(modified), false, err
		}
		matched, modified, inserted, err := runMongoUpdateOneWithUpsert(col, update)
		return boolToInt32(matched || inserted), boolToInt32(modified), inserted, err
	}
	if update.upsert && !update.exactID {
		return 0, 0, false, errors.New("Mongo gateway multi update upsert requires an exact _id equality filter")
	}
	if update.exactID {
		matched, modified, inserted, err := runMongoUpdateOneWithUpsert(col, update)
		return boolToInt32(matched || inserted), boolToInt32(modified), inserted, err
	}
	return s.runMongoFilterUpdateMany(col, update)
}

func boolToInt32(value bool) int32 {
	if value {
		return 1
	}
	return 0
}

type mongoUpdateParseError struct {
	code     int32
	codeName string
	message  string
}

func (e mongoUpdateParseError) Error() string {
	return e.message
}

func parseFastPureSetUpdateDoc(updateDoc wire.Document) (fields []collections.BSONSetField, setFieldsOK, bsonSetFieldsOK, handled bool) {
	return parseFastPureSetUpdateDocInto(updateDoc, nil)
}

func parseFastPureSetUpdateDocInto(updateDoc wire.Document, fieldsBuf []collections.BSONSetField) (fields []collections.BSONSetField, setFieldsOK, bsonSetFieldsOK, handled bool) {
	fields, setFieldsOK, bsonSetFieldsOK, _, handled = parseFastPureSetUpdateDocIntoWithNesting(updateDoc, fieldsBuf)
	return fields, setFieldsOK, bsonSetFieldsOK, handled
}

func parseFastPureSetUpdateDocIntoWithNesting(updateDoc wire.Document, fieldsBuf []collections.BSONSetField) (fields []collections.BSONSetField, setFieldsOK, bsonSetFieldsOK, needsNesting, handled bool) {
	topContents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: updateDoc})
	if !ok || len(topContents) == 0 {
		return nil, false, false, false, false
	}
	first, remaining, elemOK := bsoncore.ReadElement(topContents)
	if !elemOK || len(remaining) != 0 || len(first) < 6 {
		return nil, false, false, false, false
	}
	// Outer single element must be an embedded document keyed by "$set".
	// Exact framing is verified below and every inner element is validated
	// once in the loop, avoiding redundant recursive BSON validation passes.
	if bson.Type(first[0]) != bson.TypeEmbeddedDocument ||
		first[1] != '$' || first[2] != 's' || first[3] != 'e' || first[4] != 't' || first[5] != 0 {
		return nil, false, false, false, false
	}
	contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: first[6:]})
	if !ok || len(contents) == 0 {
		return nil, false, false, false, false
	}

	var (
		count            int
		allJSONSupported = true
		hadDuplicate     bool
		seen             map[string]int
	)
	if cap(fieldsBuf) > 0 {
		fields = fieldsBuf[:0]
	} else {
		fields = make([]collections.BSONSetField, 0, 2)
	}
	for len(contents) != 0 {
		elem, next, ok := bsoncore.ReadElement(contents)
		if !ok || len(elem) < 2 {
			return nil, false, false, false, false
		}
		nul := bytes.IndexByte(elem[1:], 0x00)
		if nul < 0 {
			return nil, false, false, false, false
		}
		kb := elem[1 : 1+nul]
		rawVal := bsoncore.Value{Type: bsoncore.Type(elem[0]), Data: elem[nul+2:]}
		if valErr := rawVal.Validate(); valErr != nil {
			return nil, false, false, false, false
		}
		count++
		if count > mongoMutationMaxTargets {
			return nil, false, false, false, false
		}
		if validateSetFieldNameBytes(kb) != nil {
			return nil, false, false, false, false
		}
		// Borrow key bytes from updateDoc with the same immutable lifetime as
		// rawVal.Data (fields[i].Value.Value).
		key := unsafe.String(unsafe.SliceData(kb), len(kb))
		rv := bson.RawValue{Type: bson.Type(rawVal.Type), Value: rawVal.Data}
		switch rv.Type {
		case bson.TypeDouble, bson.TypeString, bson.TypeObjectID, bson.TypeBoolean, bson.TypeNull, bson.TypeInt32, bson.TypeInt64:
			// Already validated by rawVal.Validate(); scalar values need neither
			// container nesting checks nor recursive JSON-support checks.
		default:
			if validateMongoMutationRawNesting(rv) != nil {
				return nil, false, false, false, false
			}
			if !needsNesting && !mongoBSONSetFieldFitsResultNesting(rv) {
				needsNesting = true
			}
			if allJSONSupported {
				if validateSupportedValue(key, rv) != nil {
					allJSONSupported = false
				}
			}
		}
		if seen != nil {
			if prevIdx, exists := seen[key]; exists {
				fields[prevIdx].Value = rv
				hadDuplicate = true
			} else {
				seen[key] = len(fields)
				fields = append(fields, collections.BSONSetField{Key: key, Value: rv})
			}
		} else {
			foundIdx := -1
			for i := range fields {
				if fields[i].Key == key {
					foundIdx = i
					break
				}
			}
			if foundIdx >= 0 {
				fields[foundIdx].Value = rv
				hadDuplicate = true
			} else {
				if len(fields) == 16 {
					seen = make(map[string]int, 32)
					for i := range fields {
						seen[fields[i].Key] = i
					}
					seen[key] = len(fields)
				}
				fields = append(fields, collections.BSONSetField{Key: key, Value: rv})
			}
		}
		contents = next
	}
	if len(fields) == 0 {
		return nil, false, false, false, false
	}
	if hadDuplicate && needsNesting {
		needsNesting = mongoBSONSetFieldsNeedNestingValidation(fields)
	}
	return fields, allJSONSupported, true, needsNesting, true
}

func validateSetFieldNameBytes(kb []byte) error {
	if len(kb) == 0 {
		return errors.New("Mongo gateway $set field name cannot be empty")
	}
	if len(kb) == 3 && kb[0] == '_' && kb[1] == 'i' && kb[2] == 'd' {
		return errors.New("Mongo gateway update cannot modify _id")
	}
	if bytes.IndexByte(kb, '.') >= 0 {
		return errors.New("Mongo gateway $set currently supports top-level fields only")
	}
	if kb[0] == '$' {
		return errors.New("Mongo gateway $set field names cannot start with $")
	}
	return nil
}

func parseMongoUpdateItem(index int, update wire.Document) (mongoUpdateItem, error) {
	return parseMongoUpdateItemInto(index, update, nil, nil)
}

func parseMongoUpdateItemInto(index int, update wire.Document, keyBuf []byte, fieldsBuf []collections.BSONSetField) (mongoUpdateItem, error) {
	var (
		hasArrayFilters bool
		hasCollation    bool
		hasHint         bool
		qVal            bson.RawValue
		hasQ            bool
		uVal            bson.RawValue
		hasU            bool
		multiVal        bson.RawValue
		hasMulti        bool
		upsertVal       bson.RawValue
		hasUpsert       bool
		scannedOK       bool
	)
	if contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: update}); ok {
		scannedOK = true
		for len(contents) != 0 {
			elem, next, ok := bsoncore.ReadElement(contents)
			if !ok || len(elem) < 2 {
				scannedOK = false
				break
			}
			nul := bytes.IndexByte(elem[1:], 0x00)
			if nul < 0 {
				scannedOK = false
				break
			}
			kb := elem[1 : 1+nul]
			valData := elem[nul+2:]
			valType := bson.Type(elem[0])
			switch string(kb) {
			case "arrayFilters":
				hasArrayFilters = true
			case "collation":
				hasCollation = true
			case "hint":
				hasHint = true
			case "q":
				if !hasQ {
					qVal = bson.RawValue{Type: valType, Value: valData}
					hasQ = true
				}
			case "u":
				if !hasU {
					uVal = bson.RawValue{Type: valType, Value: valData}
					hasU = true
				}
			case "multi":
				if !hasMulti {
					multiVal = bson.RawValue{Type: valType, Value: valData}
					hasMulti = true
				}
			case "upsert":
				if !hasUpsert {
					upsertVal = bson.RawValue{Type: valType, Value: valData}
					hasUpsert = true
				}
			}
			contents = next
		}
	}
	var (
		filter    wire.Document
		updateDoc wire.Document
		multi     bool
		upsert    bool
		err       error
	)
	if scannedOK {
		if hasArrayFilters {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: Mongo gateway update does not support arrayFilters", index)}
		}
		if hasCollation {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: Mongo gateway update does not support collation", index)}
		}
		if hasHint {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: Mongo gateway update does not support hint", index)}
		}
		if !hasQ {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("updates[%d]: Mongo command missing %q", index, "q")}
		}
		qDoc, ok := qVal.DocumentOK()
		if !ok {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("updates[%d]: Mongo command field %q must be a document", index, "q")}
		}
		filter = wire.Document(qDoc)
	} else {
		if !bson.Raw(update).Lookup("arrayFilters").IsZero() {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: Mongo gateway update does not support arrayFilters", index)}
		}
		for _, option := range []string{"collation", "hint"} {
			if !bson.Raw(update).Lookup(option).IsZero() {
				return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: Mongo gateway update does not support %s", index, option)}
			}
		}
		filter, err = requiredDocumentField(update, "q")
		if err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
	}
	var elemMatchPreds []positionalElemMatchPredicate
	var rawUpdateForPos wire.Document
	if scannedOK && hasU {
		if uDoc, ok := uVal.DocumentOK(); ok {
			rawUpdateForPos = wire.Document(uDoc)
		}
	} else if uDoc, ok := bson.Raw(update).Lookup("u").DocumentOK(); ok {
		rawUpdateForPos = wire.Document(uDoc)
	}
	if bytes.Contains(rawUpdateForPos, []byte(".$")) && updateDocumentHasPositionalOp(rawUpdateForPos) {
		var emErr error
		filter, elemMatchPreds, emErr = extractPositionalElemMatchFromFilter(filter)
		if emErr != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, emErr)}
		}
	}
	// Keep the long-standing scalar _id path allocation-light. Operator documents
	// deliberately fall through to the find parser: {_id: {$eq: ...}} is an
	// operator predicate, not an embedded-document _id.
	id, directErr := idEqualityFilterValue(filter, "update")
	directID := len(elemMatchPreds) == 0 && directErr == nil && !mongoIDOperatorDocument(id)
	var plan findPlan
	if !directID {
		plan, err = parseFindPlan(nil, filter)
		if err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
		if err := validateMongoWritePlan(plan); err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
		if len(elemMatchPreds) == 0 {
			id, directID = simplePrimaryEqualityFindValue(plan)
		}
	}
	if scannedOK {
		if hasMulti {
			var ok bool
			multi, ok = multiVal.BooleanOK()
			if !ok {
				return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("updates[%d]: Mongo command field %q must be a boolean", index, "multi")}
			}
		}
		if hasUpsert {
			var ok bool
			upsert, ok = upsertVal.BooleanOK()
			if !ok {
				return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("updates[%d]: Mongo command field %q must be a boolean", index, "upsert")}
			}
		}
	} else {
		multi, err = optionalBoolField(update, "multi")
		if err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
		upsert, err = optionalBoolField(update, "upsert")
		if err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
	}
	if upsert && len(elemMatchPreds) > 0 {
		return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: Mongo gateway update does not support $elemMatch with upsert", index)}
	}
	if upsert && !directID {
		return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: Mongo gateway update upsert requires an exact _id equality filter", index)}
	}
	var key []byte
	if directID {
		key, err = encodePrimaryKeyInto(keyBuf, id)
		if err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
	}
	if scannedOK {
		if !hasU {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("updates[%d]: Mongo command missing %q", index, "u")}
		}
		uDoc, ok := uVal.DocumentOK()
		if !ok {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("updates[%d]: Mongo command field %q must be a document", index, "u")}
		}
		updateDoc = wire.Document(uDoc)
	} else {
		updateDoc, err = requiredDocumentField(update, "u")
		if err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
	}
	return parseMongoUpdateFieldsCore(index, filter, updateDoc, multi, upsert, elemMatchPreds, id, directID, plan, key, fieldsBuf)
}

var emptyBSONDocument = wire.Document{5, 0, 0, 0, 0}

// parseMongoUpdateFieldsInto parses already-extracted query/update documents
// directly into a mongoUpdateItem without marshaling an intermediate wrapper
// BSON document.
func parseMongoUpdateFieldsInto(index int, filter, updateDoc wire.Document, multi, upsert bool, keyBuf []byte, fieldsBuf []collections.BSONSetField) (mongoUpdateItem, error) {
	var elemMatchPreds []positionalElemMatchPredicate
	if bytes.Contains(updateDoc, []byte(".$")) && updateDocumentHasPositionalOp(updateDoc) {
		var emErr error
		filter, elemMatchPreds, emErr = extractPositionalElemMatchFromFilter(filter)
		if emErr != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, emErr)}
		}
	}
	id, directErr := idEqualityFilterValue(filter, "update")
	directID := len(elemMatchPreds) == 0 && directErr == nil && !mongoIDOperatorDocument(id)
	var (
		plan findPlan
		err  error
	)
	if !directID {
		plan, err = parseFindPlan(nil, filter)
		if err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
		if err := validateMongoWritePlan(plan); err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
		if len(elemMatchPreds) == 0 {
			id, directID = simplePrimaryEqualityFindValue(plan)
		}
	}
	if upsert && len(elemMatchPreds) > 0 {
		return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: Mongo gateway update does not support $elemMatch with upsert", index)}
	}
	if upsert && !directID {
		return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: Mongo gateway update upsert requires an exact _id equality filter", index)}
	}
	var key []byte
	if directID {
		key, err = encodePrimaryKeyInto(keyBuf, id)
		if err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
	}
	return parseMongoUpdateFieldsCore(index, filter, updateDoc, multi, upsert, elemMatchPreds, id, directID, plan, key, fieldsBuf)
}

func parseMongoUpdateFieldsCore(
	index int,
	filter, updateDoc wire.Document,
	multi, upsert bool,
	elemMatchPreds []positionalElemMatchPredicate,
	id bson.RawValue,
	directID bool,
	plan findPlan,
	key []byte,
	fieldsBuf []collections.BSONSetField,
) (mongoUpdateItem, error) {
	if bsonSetFields, setFieldsOK, bsonSetFieldsOK, needsNesting, handled := parseFastPureSetUpdateDocIntoWithNesting(updateDoc, fieldsBuf); handled {
		return mongoUpdateItem{
			index:                 index,
			key:                   key,
			updateDoc:             updateDoc,
			bsonSetFields:         bsonSetFields,
			setFieldsOK:           setFieldsOK,
			bsonSetFieldsOK:       bsonSetFieldsOK,
			bsonSetNestingChecked: true,
			bsonSetNeedsNesting:   needsNesting,
			pureSet:               true,
			upsert:                upsert,
			multi:                 multi,
			id:                    id,
			plan:                  plan,
			elemMatchPreds:        elemMatchPreds,
			exactID:               directID,
		}, nil
	}
	if err := validateMongoMutationTargetCount(updateDoc); err != nil {
		return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, err)}
	}
	if err := validateMongoMutationOperandsNesting(updateDoc); err != nil {
		return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, err)}
	}
	setFields, _, setFieldsOK := mongoSetUpdateFields(updateDoc)
	bsonSetFields, bsonSetFieldNames, bsonSetFieldsOK := mongoBSONSetUpdateFields(updateDoc)
	if !setFieldsOK && bsonSetFieldsOK {
		setFields = bsonSetFieldNames
	}
	var mutation mongoMutation
	pureSet := (setFieldsOK && len(setFields) != 0) || (bsonSetFieldsOK && len(bsonSetFields) != 0)
	if pureSet && len(setFields) > mongoMutationMaxTargets {
		return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: Mongo gateway update exceeds %d target fields", index, mongoMutationMaxTargets)}
	}
	if !pureSet {
		var err error
		mutation, err = parseMongoMutation(updateDoc)
		if err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
		// MongoDB only permits replacement-style updates for a single target.
		// Detect this while parsing the full command, so a later invalid item
		// cannot leave an earlier mutation behind.
		if multi && mutation.replace != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: Mongo gateway multi update does not support replacement-style updates", index)}
		}
		if err := validatePositionalUpdateAgainstFilter(mutation, plan, elemMatchPreds, upsert); err != nil {
			return mongoUpdateItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("updates[%d]: %v", index, err)}
		}
	}
	return mongoUpdateItem{
		index:           index,
		key:             key,
		updateDoc:       updateDoc,
		setFields:       setFields,
		bsonSetFields:   bsonSetFields,
		setFieldsOK:     setFieldsOK,
		bsonSetFieldsOK: bsonSetFieldsOK,
		pureSet:         pureSet,
		mutation:        mutation,
		upsert:          upsert,
		multi:           multi,
		id:              id,
		plan:            plan,
		elemMatchPreds:  elemMatchPreds,
		exactID:         directID,
	}, nil
}

func mongoIDOperatorDocument(id bson.RawValue) bool {
	if id.Type != bson.TypeEmbeddedDocument {
		return false
	}
	elements, err := id.Document().Elements()
	if err != nil {
		return true
	}
	for _, element := range elements {
		key, err := element.KeyErr()
		if err != nil || strings.HasPrefix(key, "$") {
			return true
		}
	}
	return false
}

func mongoUpdateParseCommandError(err error) (wire.Document, error) {
	var parseErr mongoUpdateParseError
	if errors.As(err, &parseErr) {
		return commandError(parseErr.code, parseErr.codeName, parseErr.message)
	}
	return commandError(commandCodeBadValue, "BadValue", err.Error())
}

func mongoUpdateWriteCommandError(err error) (wire.Document, error) {
	code, codeName := commandCodeBadValue, "BadValue"
	if collections.IsDuplicateKeyError(err) {
		code, codeName = commandCodeDuplicateKey, "DuplicateKey"
	}
	return commandError(code, codeName, err.Error())
}

func runMongoUpdatesSequential(col *collections.Collection, updates []mongoUpdateItem) (int32, int32, error) {
	matched, modified, _, err := runMongoUpdatesSequentialWithUpserts(col, updates)
	return matched, modified, err
}

type mongoUpdateUpserted struct {
	index int
	id    bson.RawValue
}

func runMongoUpdatesSequentialWithUpserts(col *collections.Collection, updates []mongoUpdateItem) (int32, int32, []mongoUpdateUpserted, error) {
	var matched int32
	var modified int32
	var upserted []mongoUpdateUpserted
	for _, update := range updates {
		matchedOne, modifiedOne, inserted, err := runMongoUpdateOneWithUpsert(col, update)
		if err != nil {
			return 0, 0, nil, mongoUpdateErrorWithIndex(update.index, err)
		}
		if matchedOne {
			matched++
		}
		if modifiedOne {
			modified++
		}
		if inserted {
			matched++
			upserted = append(upserted, mongoUpdateUpserted{index: update.index, id: update.id})
		}
	}
	return matched, modified, upserted, nil
}

func mongoUpdateErrorWithIndex(index int, err error) error {
	if err == nil {
		return nil
	}
	prefix := fmt.Sprintf("updates[%d]:", index)
	if strings.HasPrefix(err.Error(), prefix) {
		return err
	}
	return fmt.Errorf("updates[%d]: %w", index, err)
}

func runMongoUpdateOne(col *collections.Collection, update mongoUpdateItem) (bool, bool, error) {
	matched, modified, _, err := runMongoUpdateOneWithUpsert(col, update)
	return matched, modified, err
}

func runMongoUpdateOneWithUpsert(col *collections.Collection, update mongoUpdateItem) (bool, bool, bool, error) {
	if !update.exactID {
		if update.selector == nil {
			return false, false, false, errors.New("Mongo gateway filter update has no selector")
		}
		matched, modified, err := update.selector.runMongoFilterUpdateOne(col, update)
		return matched, modified, false, err
	}
	canUseBSONSet := update.canUseBSONSetCached
	if !update.metaCapabilitiesSet {
		canUseBSONSet = mongoUpdateCanUseBSONSet(col, update)
	}
	if canUseBSONSet {
		if !update.upsert && update.budget != nil && update.budget.journal != nil {
			journal := update.budget.journal
			if err := update.budget.checkDeadline(); err != nil {
				return false, false, false, err
			}
			matched, modified, completion, err := col.UpdateBSONSetWithJournalReceipt(update.key, update.bsonSetFields)
			journal.completion, journal.err = completion, err
			// Return the checked logical outcome together with the original
			// durability error in the journal response.
			if err != nil && !(completion.Installed() && modified) {
				return false, false, false, mongoUpdateErrorWithIndex(update.index, err)
			}
			return matched, modified, false, nil
		}
		matched, modified, err := col.UpdateBSONSet(update.key, update.bsonSetFields)
		if err != nil || matched || !update.upsert {
			return matched, modified, false, mongoUpdateErrorWithIndex(update.index, err)
		}
		if err := update.budget.checkDeadline(); err != nil {
			return matched, modified, false, err
		}
		return mongoInsertUpsert(col, update)
	}
	format := normalizedMongoUpdateDocumentFormat(col)
	if format == collections.DocumentFormatBSON {
		if fastPlan, ok := buildRawBSONSetIncPlan(update); ok {
			if err := update.budget.checkDeadline(); err != nil {
				return false, false, false, err
			}
			bp := getRawBSONMutatorBuf()
			defer putRawBSONMutatorBuf(bp)
			matched, modified, err := col.Update(update.key, func(stored []byte) ([]byte, bool, error) {
				if err := validateStoredBSONFrame(stored); err != nil {
					return nil, false, fmt.Errorf("updates[%d]: %w", update.index, err)
				}
				updated, changed, fallback, err := applyRawBSONSetIncInto((*bp)[:0], stored, &fastPlan)
				if err != nil {
					return nil, false, fmt.Errorf("updates[%d]: %w", update.index, err)
				}
				if !fallback {
					if cap(updated) > cap(*bp) {
						*bp = updated
					}
					return updated, changed, nil
				}
				return applyMongoUpdateToStoredDocumentWithFormat(col, format, nil, update, stored)
			})
			if err != nil || matched || !update.upsert {
				return matched, modified, false, err
			}
			if err := update.budget.checkDeadline(); err != nil {
				return matched, modified, false, err
			}
			return mongoInsertUpsert(col, update)
		}
		if err := update.budget.checkDeadline(); err != nil {
			return false, false, false, err
		}
		matched, modified, err := col.Update(update.key, func(stored []byte) ([]byte, bool, error) {
			return applyMongoUpdateToStoredDocumentWithFormat(col, format, nil, update, stored)
		})
		if err != nil || matched || !update.upsert {
			return matched, modified, false, err
		}
		if err := update.budget.checkDeadline(); err != nil {
			return matched, modified, false, err
		}
		return mongoInsertUpsert(col, update)
	}
	materializer, err := storedDocumentMaterializerForCollection(col)
	if err != nil {
		return false, false, false, fmt.Errorf("updates[%d]: %w", update.index, err)
	}
	if materializer != nil {
		defer func() { _ = materializer.Close() }()
	}
	// Materializer setup can acquire a snapshot and refresh buffered template
	// state. Recheck immediately before the non-interruptible collection update
	// so a short command deadline cannot publish after that setup work.
	if err := update.budget.checkDeadline(); err != nil {
		return false, false, false, err
	}
	matched, modified, err := col.Update(update.key, func(stored []byte) ([]byte, bool, error) {
		return applyMongoUpdateToStoredDocumentWithFormat(col, format, materializer, update, stored)
	})
	if err != nil || matched || !update.upsert {
		return matched, modified, false, err
	}
	if err := update.budget.checkDeadline(); err != nil {
		return matched, modified, false, err
	}
	return mongoInsertUpsert(col, update)
}

func mongoInsertUpsert(col *collections.Collection, update mongoUpdateItem) (bool, bool, bool, error) {
	doc, err := mongoUpsertDocument(update)
	if err != nil {
		return false, false, false, err
	}
	key, stored, err := prepareInsertDocument(doc, col.MetaView().Options.DocumentFormat)
	if err != nil {
		return false, false, false, err
	}
	if !bytes.Equal(key, update.key) {
		return false, false, false, errors.New("Mongo gateway update cannot modify _id")
	}
	responseReservation, err := update.budget.reserveUpsertResponse(mongoUpdateUpserted{index: update.index, id: update.id})
	if err != nil {
		return false, false, false, err
	}
	if update.budget != nil && update.budget.beforeUpsertInsertHook != nil {
		update.budget.beforeUpsertInsertHook()
	}
	if err := update.budget.checkDeadline(); err != nil {
		update.budget.refundResponseBytes(responseReservation)
		return false, false, false, err
	}
	if _, err := col.Insert(key, stored); err != nil {
		update.budget.refundResponseBytes(responseReservation)
		return false, false, false, err
	}
	return false, false, true, nil
}

func (s *Server) validateMongoMissingCollectionUpsert(update mongoUpdateItem) error {
	doc, err := mongoUpsertDocument(update)
	if err != nil {
		return mongoUpdateErrorWithIndex(update.index, err)
	}
	key, _, err := prepareInsertDocument(doc, s.DefaultCollectionOptions.DocumentFormat)
	if err != nil {
		return mongoUpdateErrorWithIndex(update.index, err)
	}
	if !bytes.Equal(key, update.key) {
		return mongoUpdateErrorWithIndex(update.index, errors.New("Mongo gateway update cannot modify _id"))
	}
	return nil
}

// validateMongoMissingCollectionFirstUpsert remains the single-item helper
// used by findAndModify. Multi-update admission validates the actual selected
// candidate below because unordered response admission may skip earlier items.
func (s *Server) validateMongoMissingCollectionFirstUpsert(updates []mongoUpdateItem) error {
	for _, update := range updates {
		if update.upsert {
			return s.validateMongoMissingCollectionUpsert(update)
		}
	}
	return nil
}

// mongoMissingCollectionFirstUpsertResponseAdmission previews upsert response
// entries until one can create an otherwise missing collection. The copied
// budget makes this pre-catalog check side-effect free; runMongoUpdateCommand
// later consumes the same reservations and preserves indexed ordered/unordered
// behavior. If no upsert can be admitted, its complete bounded response is
// returned without creating a catalog entry.
func (s *Server) mongoMissingCollectionFirstUpsertResponseAdmission(updates []mongoUpdateItem, budget *mongoWriteBudget, ordered bool) (int, bool, []mongoWriteError, error) {
	preview := *budget
	writeErrors := make([]mongoWriteError, 0)
	for _, update := range updates {
		// Replay exact-ID target admission in command order. The actual command
		// reserves one target before each exact-ID update, including a no-match
		// non-upsert. Without this, a later upsert could appear admissible,
		// create the catalog, then fail after an earlier item consumes the last
		// target reservation.
		if update.exactID {
			if targetErr := preview.reserveTarget(); targetErr != nil {
				if reserveErr := preview.reserveError(); reserveErr != nil {
					if terminalErr := preview.reserveTerminalError(); terminalErr != nil {
						return -1, false, nil, terminalErr
					}
					writeErrors = append(writeErrors, mongoWriteError{index: update.index, err: reserveErr})
					return -1, false, writeErrors, nil
				}
				writeErrors = append(writeErrors, mongoWriteError{index: update.index, err: targetErr})
				if ordered {
					return -1, false, writeErrors, nil
				}
				continue
			}
		}
		if !update.upsert {
			continue
		}
		if _, err := preview.upsertResponseBytesAvailable(mongoUpdateUpserted{index: update.index, id: update.id}); err == nil {
			// Validate exactly the upsert that would cause a first-write catalog
			// creation. An unordered oversized earlier item can be skipped, so
			// validating only the first upsert would otherwise create an empty
			// collection for a later semantically invalid candidate.
			if validateErr := s.validateMongoMissingCollectionUpsert(update); validateErr == nil {
				return update.index, true, writeErrors, nil
			} else if reserveErr := preview.reserveError(); reserveErr != nil {
				if terminalErr := preview.reserveTerminalError(); terminalErr != nil {
					return -1, false, nil, terminalErr
				}
				writeErrors = append(writeErrors, mongoWriteError{index: update.index, err: reserveErr})
				return -1, false, writeErrors, nil
			} else {
				writeErrors = append(writeErrors, mongoWriteError{index: update.index, err: validateErr})
				if ordered {
					return -1, false, writeErrors, nil
				}
				continue
			}
		} else if reserveErr := preview.reserveError(); reserveErr != nil {
			if terminalErr := preview.reserveTerminalError(); terminalErr != nil {
				return -1, false, nil, terminalErr
			}
			writeErrors = append(writeErrors, mongoWriteError{index: update.index, err: reserveErr})
			return -1, false, writeErrors, nil
		} else {
			writeErrors = append(writeErrors, mongoWriteError{index: update.index, err: err})
			if ordered {
				return -1, false, writeErrors, nil
			}
		}
	}
	return -1, false, writeErrors, nil
}

func mongoUpsertDocument(update mongoUpdateItem) (wire.Document, error) {
	base, err := marshalDocument(bson.D{{Key: "_id", Value: update.id}})
	if err != nil {
		return nil, err
	}
	var doc wire.Document
	if update.pureSet {
		if update.bsonSetFieldsOK && !update.setFieldsOK {
			doc, _, err = applyBSONSetUpdate(base, update.bsonSetFields)
		} else {
			doc, _, err = applySetUpdate(base, update.updateDoc)
		}
	} else {
		doc, _, err = applyMongoMutationWithOptions(base, update.mutation, true)
	}
	if err != nil {
		return nil, err
	}
	return doc, nil
}

func runMongoUpdateBatch(col *collections.Collection, updates []mongoUpdateItem) (int32, int32, bool, error) {
	results, batched, err := runMongoUpdateBatchResults(col, updates)
	var matched int32
	var modified int32
	if err != nil || !batched {
		return matched, modified, batched, err
	}
	for _, result := range results {
		if result.Matched {
			matched++
		}
		if result.Modified {
			modified++
		}
	}
	return matched, modified, true, nil
}

func runMongoUpdateBatchResults(col *collections.Collection, updates []mongoUpdateItem) ([]collections.UpdateBatchResult, bool, error) {
	return runMongoUpdateBatchResultsWithJournal(col, updates, nil)
}

func runMongoUpdateBatchResultsWithJournal(col *collections.Collection, updates []mongoUpdateItem, journal *standaloneOperationJournalOutcome) ([]collections.UpdateBatchResult, bool, error) {
	canBatch, canBSONSet := mongoUpdateItemsBatchCapabilities(col, updates)
	if !canBatch {
		return make([]collections.UpdateBatchResult, len(updates)), false, nil
	}
	if canBSONSet {
		var inlineItems [32]collections.BSONSetUpdateBatchItem
		var items []collections.BSONSetUpdateBatchItem
		if len(updates) <= len(inlineItems) {
			items = inlineItems[:len(updates)]
		} else {
			items = make([]collections.BSONSetUpdateBatchItem, len(updates))
		}
		for i, update := range updates {
			items[i] = collections.BSONSetUpdateBatchItem{
				DocumentID: update.key,
				Fields:     update.bsonSetFields,
			}
		}
		if len(updates) > 0 && updates[0].budget != nil && updates[0].budget.beforeNativeUpdateBatchHook != nil {
			updates[0].budget.beforeNativeUpdateBatchHook()
		}
		if len(updates) > 0 && updates[0].budget != nil {
			if err := updates[0].budget.checkDeadline(); err != nil {
				return nil, false, err
			}
		}
		if journal != nil {
			results, batched, completion, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChangesWithJournalReceipt(items)
			journal.completion, journal.err = completion, err
			return results, batched, err
		}
		return col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(items)
	}
	format := normalizedMongoUpdateDocumentFormat(col)
	var materializer *collections.StoredDocumentJSONMaterializer
	if format != collections.DocumentFormatBSON {
		var err error
		materializer, err = storedDocumentMaterializerForCollection(col)
		if err != nil {
			return nil, false, err
		}
		if materializer != nil {
			defer func() { _ = materializer.Close() }()
		}
	}
	items := make([]collections.UpdateBatchItem, len(updates))
	for i, update := range updates {
		update := update
		if format == collections.DocumentFormatBSON {
			if fastPlan, ok := buildRawBSONSetIncPlan(update); ok {
				plan := fastPlan
				items[i] = collections.UpdateBatchItem{
					DocumentID: update.key,
					Update: func(stored []byte) ([]byte, bool, error) {
						if err := validateStoredBSONFrame(stored); err != nil {
							return nil, false, fmt.Errorf("updates[%d]: %w", update.index, err)
						}
						updated, changed, fallback, err := applyRawBSONSetInc(stored, &plan)
						if err != nil {
							return nil, false, fmt.Errorf("updates[%d]: %w", update.index, err)
						}
						if !fallback {
							return updated, changed, nil
						}
						return applyMongoUpdateToStoredDocumentWithFormat(col, format, nil, update, stored)
					},
				}
				continue
			}
		}
		items[i] = collections.UpdateBatchItem{
			DocumentID: update.key,
			Update: func(stored []byte) ([]byte, bool, error) {
				return applyMongoUpdateToStoredDocumentWithFormat(col, format, materializer, update, stored)
			},
		}
	}
	if len(updates) > 0 && updates[0].budget != nil && updates[0].budget.beforeNativeUpdateBatchHook != nil {
		updates[0].budget.beforeNativeUpdateBatchHook()
	}
	if len(updates) > 0 && updates[0].budget != nil {
		if err := updates[0].budget.checkDeadline(); err != nil {
			return nil, false, err
		}
	}
	results, batched, err := col.UpdateBatchIfNoSecondaryUniqueIndexChanges(items)
	if !batched {
		if results == nil {
			results = make([]collections.UpdateBatchResult, len(updates))
		}
		return results, false, err
	}
	if err != nil {
		return nil, true, err
	}
	return results, true, nil
}

func applyMongoUpdateToStoredDocument(col *collections.Collection, materializer *collections.StoredDocumentJSONMaterializer, update mongoUpdateItem, stored []byte) ([]byte, bool, error) {
	return applyMongoUpdateToStoredDocumentWithFormat(col, normalizedMongoUpdateDocumentFormat(col), materializer, update, stored)
}

func applyMongoUpdateToStoredDocumentWithFormat(col *collections.Collection, format collections.DocumentFormat, materializer *collections.StoredDocumentJSONMaterializer, update mongoUpdateItem, stored []byte) ([]byte, bool, error) {
	raw, err := storedDocumentToBSONWithFormat(col, format, materializer, stored)
	if err != nil {
		return nil, false, fmt.Errorf("updates[%d]: %w", update.index, err)
	}
	var updated wire.Document
	var changed bool
	if update.pureSet {
		if format == collections.DocumentFormatBSON && update.bsonSetFieldsOK {
			updated, changed, err = applyBSONSetUpdate(raw, update.bsonSetFields)
		} else {
			updated, changed, err = applySetUpdate(raw, update.updateDoc)
		}
	} else {
		updated, changed, err = applyMongoMutationWithContext(raw, update.mutation, false, update.plan, update.elemMatchPreds)
	}
	if err != nil {
		return nil, false, fmt.Errorf("updates[%d]: %w", update.index, err)
	}
	updatedKey, encoded, err := prepareInsertDocument(updated, format)
	if err != nil {
		return nil, false, fmt.Errorf("updates[%d]: %w", update.index, err)
	}
	if !bytes.Equal(updatedKey, update.key) {
		return nil, false, fmt.Errorf("updates[%d]: Mongo gateway update cannot modify _id", update.index)
	}
	if !changed {
		return nil, false, nil
	}
	return encoded, true, nil
}

var mongoUpdateResultChanPool = sync.Pool{
	New: func() any {
		return make(chan mongoUpdateCoalescerResult, 1)
	},
}

func getMongoUpdateResultChan() chan mongoUpdateCoalescerResult {
	return mongoUpdateResultChanPool.Get().(chan mongoUpdateCoalescerResult)
}

func putMongoUpdateResultChan(done chan mongoUpdateCoalescerResult) {
	if done == nil {
		return
	}
	mongoUpdateResultChanPool.Put(done)
}

const (
	maxRetainedMongoUpdateLFQueueCap        = 256
	defaultUpdateCoalescingStickyIdleWindow = 5 * time.Millisecond
	defaultUpdateCoalescingStickySoloLimit  = 8

	// Fast/relaxed standalone COW updates at low concurrency (w<=4) achieve
	// higher throughput and lower latency by running BSON read/rewrite/encode
	// concurrently across cores via optimistic MVCC rather than serializing all
	// preparation on one hot worker before CommitNative. Higher concurrency
	// (w>=5), hot-key row conflicts, or slow/durable waves (>=500us) escalate
	// automatically to the coalescing hot worker.
	fastParallelUpdateMaxInFlight = 4

	// Adaptive group-commit linger bounds for slow/durable commit waves.
	// Engaged only when recent waves run in the durable fsync regime
	// (>= durableLingerSlowWaveThreshold) and concurrent writers > 1.
	durableLingerSlowWaveThreshold = 500 * time.Microsecond
	durableLingerMin               = 150 * time.Microsecond
	durableLingerMax               = 350 * time.Microsecond
	durableLingerMinBudgetMargin   = 2 * time.Millisecond
)

var errMongoUpdateCoalescerBatchAborted = errors.New("mongo gateway update coalescer batch aborted")

type mongoUpdateCoalescer struct {
	maxDelay          time.Duration
	maxBatch          int
	maxQueueCap       int
	idleTTL           time.Duration
	useLeaderFollower bool
	requests          chan mongoUpdateCoalescerRequest
	wakeCh            chan struct{}
	stoppedCh         chan struct{}
	done              chan struct{}
	server            *Server
	name              string
	execMu            sync.Mutex
	_                 [64]byte
	inFlight          atomic.Int32
	_                 [60]byte
	stoppedFlag       atomic.Bool
	inlineExecs       atomic.Uint64
	workerBatches     atomic.Uint64
	mu                sync.RWMutex
	stopped           bool
	enqueueMu         sync.RWMutex

	// Single-mutex ring-buffer + hot-worker state for maxDelay == 0.
	// Uncontended w=1 runs inline; contended updates run on one hot worker
	// goroutine for L1/L2 cache affinity and zero inter-batch wakeup bubbles.
	lfMu                     sync.Mutex
	lfStopped                bool
	lfInlineRunning          bool
	lfParallelRunning        int
	lfParallelConflictStreak int
	lfWorkerBusy             bool
	lfWorkerWaitingInline    bool
	lfSticky                 bool
	lfWorkerStarted          bool
	lfDoneClosed             bool
	lfQueue                  []mongoUpdateCoalescerRequest
	lfHead                   int
	lfLen                    int
	lfLingerTarget           int
	lfLingerDeadline         time.Time
	lfWakeCh                 chan struct{}
	lfSpaceCh                chan struct{}
	stickyIdleWindow         time.Duration
	lingerMinOverride        time.Duration // test-only override; <= 0 uses durableLingerMin
	lingerMaxOverride        time.Duration // test-only override; <= 0 uses durableLingerMax

	// Lazy idle eviction timer state for maxDelay == 0 (zero goroutines while idle).
	idleMu           sync.Mutex
	idleTimer        *time.Timer
	idleLastActivity uint64
	idleTimerPending bool
	idleStopped      bool
	idleWaitCh       chan struct{}

	// Scratch buffers owned exclusively by the single hot worker (maxDelay == 0) or delay worker (maxDelay > 0).
	batchBuf         []mongoUpdateCoalescerRequest
	updatesBuf       []mongoUpdateItem
	bsonItemsBuf     []collections.BSONSetUpdateBatchItem
	dupSeen          map[string]struct{}
	lastWaveInFlight int

	// testWaveHook is an optional test-only callback invoked once per executed
	// wave (with the wave's batch size) to simulate durable fsync latency and
	// observe coalesced batch sizes deterministically.
	testWaveHook func(batchLen int)
}

type mongoUpdateCoalescerRequest struct {
	col       *collections.Collection
	item      mongoUpdateItem
	done      chan mongoUpdateCoalescerResult
	completed bool
}

type mongoUpdateCoalescerResult struct {
	matched  bool
	modified bool
	err      error
}

func (s *Server) runMongoUpdateCoalesced(name string, col *collections.Collection, update mongoUpdateItem) (bool, bool, error) {
	if err := update.budget.checkDeadline(); err != nil {
		return false, false, err
	}
	canUseBatch := update.canUseBatchCached
	if !update.metaCapabilitiesSet {
		canUseBatch = mongoUpdateCanUseBatch(col, update)
	}
	if !canUseBatch {
		return runMongoUpdateOne(col, update)
	}
	coalescer := s.mongoUpdateCoalescer(name)
	if coalescer == nil {
		return runMongoUpdateOne(col, update)
	}
	coalescer.inFlight.Add(1)
	defer coalescer.inFlight.Add(-1)

	if coalescer.useLeaderFollower {
		return coalescer.submitFastPath(col, update)
	}

	prepareMongoUpdateItemBSONSetSpec(col, &update)
	done := getMongoUpdateResultChan()
	if !coalescer.enqueue(mongoUpdateCoalescerRequest{col: col, item: update, done: done}) {
		putMongoUpdateResultChan(done)
		if err := update.budget.checkDeadline(); err != nil {
			return false, false, err
		}
		return runMongoUpdateOne(col, update)
	}
	result, received := coalescer.waitForUpdateResultReceived(done)
	if received {
		putMongoUpdateResultChan(done)
	}
	return result.matched, result.modified, result.err
}

func (c *mongoUpdateCoalescer) canParallelNativeBSONSet(col *collections.Collection, update mongoUpdateItem) bool {
	if col == nil || c.testWaveHook != nil || update.upsert || !update.exactID {
		return false
	}
	if update.budget != nil && update.budget.journal != nil {
		return false
	}
	canUseBSONSet := update.canUseBSONSetCached
	if !update.metaCapabilitiesSet {
		canUseBSONSet = mongoUpdateCanUseBSONSet(col, update)
	}
	return canUseBSONSet && col.CanParallelNativeBSONSet()
}

func prepareMongoUpdateItemBSONSetSpec(col *collections.Collection, update *mongoUpdateItem) {
	if update == nil || !update.exactID || !update.bsonSetFieldsOK || update.bsonSetSpec.Prepared() {
		return
	}
	canUseBSONSet := update.canUseBSONSetCached
	if !update.metaCapabilitiesSet {
		if !mongoUpdateCanUseBSONSet(col, *update) {
			return
		}
		canUseBSONSet = true
	}
	if !canUseBSONSet {
		return
	}
	if !update.bsonSetNestingChecked {
		update.bsonSetNeedsNesting = mongoBSONSetFieldsNeedNestingValidation(update.bsonSetFields)
		update.bsonSetNestingChecked = true
	}
	if update.bsonSetNeedsNesting {
		return
	}
	if spec, err := collections.PrepareBSONSetUpdateSpec(update.bsonSetFields); err == nil {
		update.bsonSetSpec = spec
	}
}

func (c *mongoUpdateCoalescer) submitFastPath(col *collections.Collection, update mongoUpdateItem) (bool, bool, error) {
	parallelEligible := c.canParallelNativeBSONSet(col, update)
	if inFlight := c.inFlight.Load(); inFlight > 1 && (!parallelEligible || inFlight > fastParallelUpdateMaxInFlight) {
		prepareMongoUpdateItemBSONSetSpec(col, &update)
	}
	for {
		c.lfMu.Lock()
		if c.lfStopped {
			c.lfMu.Unlock()
			if err := update.budget.checkDeadline(); err != nil {
				return false, false, err
			}
			return runMongoUpdateOne(col, update)
		}
		if !c.lfWorkerBusy && !c.lfSticky && c.lfLen == 0 {
			if parallelEligible {
				if !c.lfInlineRunning && c.lfParallelRunning < fastParallelUpdateMaxInFlight && c.inFlight.Load() <= fastParallelUpdateMaxInFlight {
					c.lfParallelRunning++
					c.lfMu.Unlock()
					return c.runParallelInlineFastPath(col, update)
				}
			} else if !c.lfInlineRunning && c.lfParallelRunning == 0 {
				c.lfInlineRunning = true
				c.lfMu.Unlock()
				return c.runInlineFastPath(col, update)
			}
		}
		if c.maxQueueCap > 0 && c.lfLen >= c.maxQueueCap {
			if c.lfSpaceCh == nil {
				c.lfSpaceCh = make(chan struct{})
			}
			spaceCh := c.lfSpaceCh
			c.lfMu.Unlock()

			if err := waitForLFSpaceOrDeadline(spaceCh, update.budget); err != nil {
				return false, false, err
			}
			continue
		}
		stickyThreshold := int32(3)
		if parallelEligible {
			stickyThreshold = fastParallelUpdateMaxInFlight + 1
		}
		if c.inFlight.Load() >= stickyThreshold {
			c.lfSticky = true
		}
		done := getMongoUpdateResultChan()
		c.lfPushLocked(mongoUpdateCoalescerRequest{col: col, item: update, done: done})
		wake := false
		if !c.lfInlineRunning && c.lfParallelRunning == 0 && !c.lfWorkerBusy {
			c.lfWorkerBusy = true
			wake = c.ensureHotWorkerLocked()
		} else if c.lfLingerTarget > 0 && (c.lfLen >= c.lfLingerTarget ||
			(update.budget != nil && !update.budget.deadline.IsZero() &&
				!c.lfLingerDeadline.IsZero() &&
				update.budget.deadline.Before(c.lfLingerDeadline.Add(durableLingerMinBudgetMargin)))) {
			wake = true
		}
		c.lfMu.Unlock()
		if wake {
			c.signalLFWake()
		}

		res := <-done
		putMongoUpdateResultChan(done)
		return res.matched, res.modified, res.err
	}
}

func waitForLFSpaceOrDeadline(spaceCh <-chan struct{}, budget *mongoWriteBudget) error {
	if budget == nil || budget.deadline.IsZero() {
		<-spaceCh
		return nil
	}
	remaining := time.Until(budget.deadline)
	if remaining <= 0 {
		return budget.checkDeadline()
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-spaceCh:
		return budget.checkDeadline()
	case <-timer.C:
		return budget.checkDeadline()
	}
}

const fastParallelUpdateConflictLatchStreak = 3

func (c *mongoUpdateCoalescer) runParallelInlineFastPath(col *collections.Collection, update mongoUpdateItem) (bool, bool, error) {
	var contended bool
	defer func() {
		c.finishParallelInlineFastPath(contended)
	}()
	c.inlineExecs.Add(1)
	matched, modified, hitConflict, err := col.UpdateBSONSetParallel(update.key, update.bsonSetFields)
	contended = hitConflict
	return matched, modified, mongoUpdateErrorWithIndex(update.index, err)
}

func (c *mongoUpdateCoalescer) finishParallelInlineFastPath(contended bool) {
	c.lfMu.Lock()
	c.lfParallelRunning--
	if contended {
		c.lfParallelConflictStreak++
		if c.lfParallelConflictStreak >= fastParallelUpdateConflictLatchStreak {
			c.lfSticky = true
		}
	} else {
		c.lfParallelConflictStreak = 0
	}
	if c.lfParallelRunning > 0 || c.lfInlineRunning {
		c.lfMu.Unlock()
		return
	}
	wake := c.lfWorkerWaitingInline
	c.lfWorkerWaitingInline = false
	if c.lfLen > 0 {
		c.lfWorkerBusy = true
		if c.ensureHotWorkerLocked() {
			wake = true
		}
		c.lfMu.Unlock()
		if wake {
			c.signalLFWake()
		}
		return
	}
	if c.lfStopped {
		if c.lfWorkerStarted {
			wake = true
		} else {
			c.closeDoneLocked()
		}
	}
	c.lfMu.Unlock()
	if wake {
		c.signalLFWake()
	}
}

func (c *mongoUpdateCoalescer) runInlineFastPath(col *collections.Collection, update mongoUpdateItem) (bool, bool, error) {
	defer c.finishInlineFastPath()
	c.inlineExecs.Add(1)
	if c.testWaveHook != nil {
		c.testWaveHook(1)
	}
	return runMongoUpdateOne(col, update)
}

func (c *mongoUpdateCoalescer) finishInlineFastPath() {
	c.lfMu.Lock()
	c.lfInlineRunning = false
	if c.lfParallelRunning > 0 {
		c.lfMu.Unlock()
		return
	}
	wake := c.lfWorkerWaitingInline
	c.lfWorkerWaitingInline = false
	if c.lfLen > 0 {
		c.lfWorkerBusy = true
		if c.ensureHotWorkerLocked() {
			wake = true
		}
		c.lfMu.Unlock()
		if wake {
			c.signalLFWake()
		}
		return
	}
	if c.lfStopped {
		if c.lfWorkerStarted {
			wake = true
		} else {
			c.closeDoneLocked()
		}
	}
	c.lfMu.Unlock()
	if wake {
		c.signalLFWake()
	}
}

// ensureHotWorkerLocked spawns the single hot worker goroutine on first contention.
// Returns true if the worker was already running and needs a wakeup signal.
func (c *mongoUpdateCoalescer) ensureHotWorkerLocked() bool {
	if c.lfWorkerStarted {
		return true
	}
	if c.lfWakeCh == nil {
		c.lfWakeCh = make(chan struct{}, 1)
	}
	c.lfWorkerStarted = true
	go c.run()
	return false
}

func (c *mongoUpdateCoalescer) signalLFWake() {
	if c == nil || c.lfWakeCh == nil {
		return
	}
	select {
	case c.lfWakeCh <- struct{}{}:
	default:
	}
}

func computeDurableLinger(lastWaveDur time.Duration, earliestDeadline time.Time) time.Duration {
	return computeDurableLingerWithBounds(lastWaveDur, earliestDeadline, durableLingerMin, durableLingerMax)
}

func computeDurableLingerWithBounds(lastWaveDur time.Duration, earliestDeadline time.Time, minLinger, maxLinger time.Duration) time.Duration {
	if lastWaveDur < durableLingerSlowWaveThreshold {
		return 0
	}
	if minLinger <= 0 {
		minLinger = durableLingerMin
	}
	if maxLinger <= 0 {
		maxLinger = durableLingerMax
	}
	if maxLinger < minLinger {
		maxLinger = minLinger
	}
	linger := lastWaveDur / 8
	if linger < minLinger {
		linger = minLinger
	} else if linger > maxLinger {
		linger = maxLinger
	}
	if !earliestDeadline.IsZero() {
		remaining := time.Until(earliestDeadline)
		if remaining <= durableLingerMinBudgetMargin {
			return 0
		}
		if remaining < linger {
			linger = remaining / 2
		}
	}
	return linger
}

func (c *mongoUpdateCoalescer) lfEarliestDeadlineLocked() time.Time {
	var earliest time.Time
	qLen := len(c.lfQueue)
	if qLen == 0 || c.lfLen == 0 {
		return earliest
	}
	idx := c.lfHead
	for i := 0; i < c.lfLen; i++ {
		if b := c.lfQueue[idx].item.budget; b != nil && !b.deadline.IsZero() {
			if earliest.IsZero() || b.deadline.Before(earliest) {
				earliest = b.deadline
			}
		}
		idx++
		if idx == qLen {
			idx = 0
		}
	}
	return earliest
}

func (c *mongoUpdateCoalescer) runHotWorker() {
	defer func() {
		c.markStopped()
		c.lfMu.Lock()
		c.lfWorkerBusy = false
		c.lfWorkerWaitingInline = false
		c.lfSticky = false
		c.lfLingerTarget = 0
		c.lfLingerDeadline = time.Time{}
		c.closeDoneLocked()
		c.lfMu.Unlock()
	}()

	var stickyTimer *time.Timer
	var stickyC <-chan time.Time
	stopStickyTimer := func() {
		if stickyTimer == nil {
			return
		}
		if !stickyTimer.Stop() {
			select {
			case <-stickyTimer.C:
			default:
			}
		}
		stickyC = nil
	}
	ensureStickyTimer := func(window time.Duration) {
		if stickyC != nil {
			return
		}
		if window <= 0 {
			window = defaultUpdateCoalescingStickyIdleWindow
		}
		if stickyTimer == nil {
			stickyTimer = time.NewTimer(window)
		} else {
			stickyTimer.Reset(window)
		}
		stickyC = stickyTimer.C
	}
	defer stopStickyTimer()

	var lingerTimer *time.Timer
	stopLingerTimer := func() {
		if lingerTimer == nil {
			return
		}
		if !lingerTimer.Stop() {
			select {
			case <-lingerTimer.C:
			default:
			}
		}
	}
	defer stopLingerTimer()

	soloStreak := 0
	var workerOps uint64
	var stickyArmedAt uint64
	var lastWaveDur time.Duration
	lingerTarget := 0
	prevWaveLen := 0
	prevWaveSlow := false
	resetLingerState := func() {
		lastWaveDur = 0
		lingerTarget = 0
		prevWaveLen = 0
		prevWaveSlow = false
	}
	updateLingerState := func(curLen, maxTake, observedInFlight int, waveDur time.Duration, lingered bool) {
		lastWaveDur = waveDur
		if waveDur < durableLingerSlowWaveThreshold {
			lingerTarget = 0
			prevWaveLen = curLen
			prevWaveSlow = false
			return
		}
		inFlightClamped := min(maxTake, observedInFlight)
		if lingered && curLen < lingerTarget {
			// Fewer writers arrived than expected while lingering: adapt down in 1 wave
			// (e.g. w8 -> w4 adapts to 4; w8 -> w1 resets to 1 so w1 pays zero linger),
			// while preserving in-flight concurrency if delayed writers arrived during
			// this wave's fsync so the next wave resynchronizes immediately.
			lingerTarget = max(curLen, inFlightClamped)
		} else if prevWaveSlow && prevWaveLen == 1 && curLen >= 2 {
			// Cold-start 1 + (N-1) convergence: active writers is prevWaveLen + curLen.
			target := min(maxTake, prevWaveLen+curLen)
			if inFlightClamped > target {
				target = inFlightClamped
			}
			lingerTarget = target
		} else if curLen >= 2 {
			lingerTarget = max(curLen, inFlightClamped)
		} else if inFlightClamped >= 2 {
			// Solo durable wave with another writer already waiting behind it (e.g. w=2 cold start).
			lingerTarget = inFlightClamped
		} else {
			lingerTarget = 1
		}
		prevWaveLen = curLen
		prevWaveSlow = true
	}

	for {
		c.lfMu.Lock()
		if c.lfInlineRunning || c.lfParallelRunning > 0 {
			c.lfWorkerBusy = false
			c.lfWorkerWaitingInline = true
			c.lfMu.Unlock()
			<-c.lfWakeCh
			continue
		}
		if c.lfLen == 0 {
			if c.lfStopped {
				c.lfWorkerBusy = false
				c.lfMu.Unlock()
				return
			}
			if soloStreak >= defaultUpdateCoalescingStickySoloLimit {
				c.lfSticky = false
				c.lfParallelConflictStreak = 0
				soloStreak = 0
				resetLingerState()
			}
			sticky := c.lfSticky
			stickyWindow := c.stickyIdleWindow
			c.lfWorkerBusy = false
			c.lfMu.Unlock()

			if sticky {
				if stickyC == nil {
					stickyArmedAt = workerOps
					ensureStickyTimer(stickyWindow)
				}
			} else if stickyC != nil {
				stopStickyTimer()
			}
			select {
			case <-c.lfWakeCh:
			case <-stickyC:
				stickyC = nil
				if workerOps == stickyArmedAt {
					c.lfMu.Lock()
					if c.lfLen == 0 && !c.lfWorkerBusy {
						c.lfSticky = false
						c.lfParallelConflictStreak = 0
						soloStreak = 0
						resetLingerState()
					}
					c.lfMu.Unlock()
				}
			case <-c.stoppedCh:
			}
			continue
		}

		c.lfWorkerBusy = true
		maxTake := max(1, c.maxBatch)
		lingered := false
		if !c.lfStopped && lastWaveDur >= durableLingerSlowWaveThreshold && lingerTarget > 1 {
			target := min(lingerTarget, maxTake)
			if c.lfLen < target {
				if linger := computeDurableLingerWithBounds(lastWaveDur, c.lfEarliestDeadlineLocked(), c.lingerMinOverride, c.lingerMaxOverride); linger > 0 {
					lingered = true
					c.lfLingerTarget = target
					c.lfLingerDeadline = time.Now().Add(linger)
					if lingerTimer == nil {
						lingerTimer = time.NewTimer(linger)
					} else {
						lingerTimer.Reset(linger)
					}
					c.lfMu.Unlock()

					lingerFired := false
				lingerWait:
					for {
						select {
						case <-c.lfWakeCh:
							c.lfMu.Lock()
							if c.lfStopped || c.lfLen >= target {
								c.lfLingerTarget = 0
								c.lfLingerDeadline = time.Time{}
								break lingerWait
							}
							if earliest := c.lfEarliestDeadlineLocked(); !earliest.IsZero() &&
								!c.lfLingerDeadline.IsZero() &&
								earliest.Before(c.lfLingerDeadline.Add(durableLingerMinBudgetMargin)) {
								c.lfLingerTarget = 0
								c.lfLingerDeadline = time.Time{}
								break lingerWait
							}
							c.lfMu.Unlock()
						case <-lingerTimer.C:
							lingerFired = true
							c.lfMu.Lock()
							c.lfLingerTarget = 0
							c.lfLingerDeadline = time.Time{}
							break lingerWait
						case <-c.stoppedCh:
							c.lfMu.Lock()
							c.lfLingerTarget = 0
							c.lfLingerDeadline = time.Time{}
							break lingerWait
						}
					}
					if !lingerFired {
						stopLingerTimer()
					}
				}
			}
		}

		if c.lfLen == 0 {
			c.lfMu.Unlock()
			continue
		}
		workerOps++
		need := min(c.lfLen, maxTake)
		if need == 1 {
			req := c.lfPopFrontLocked()
			if c.inFlight.Load() >= 3 {
				c.lfSticky = true
				soloStreak = 0
			} else {
				soloStreak++
			}
			c.lfMu.Unlock()

			waveStart := time.Now()
			observedInFlight := c.runHotWorkerSolo(req)
			waveDur := time.Since(waveStart)
			updateLingerState(1, maxTake, observedInFlight, waveDur, lingered)
			continue
		}

		if cap(c.batchBuf) < need {
			initCap := max(need, min(maxTake, 32))
			c.batchBuf = make([]mongoUpdateCoalescerRequest, 0, initCap)
		}
		batch := c.lfDrainIntoLocked(c.batchBuf[:0], maxTake)
		batchLen := len(batch)
		c.lfSticky = true
		soloStreak = 0
		c.lfMu.Unlock()

		waveStart := time.Now()
		observedInFlight := c.runHotWorkerBatch(batch)
		waveDur := time.Since(waveStart)
		updateLingerState(batchLen, maxTake, observedInFlight, waveDur, lingered)
	}
}

func (c *mongoUpdateCoalescer) runHotWorkerSolo(req mongoUpdateCoalescerRequest) int {
	c.workerBatches.Add(1)
	if err := req.item.budget.checkDeadline(); err != nil {
		completeMongoUpdateCoalescerRequest(&req, mongoUpdateCoalescerResult{err: err})
		return 0
	}
	defer func() {
		if r := recover(); r != nil {
			if !req.completed && req.done != nil {
				req.completed = true
				select {
				case req.done <- mongoUpdateCoalescerResult{err: errMongoUpdateCoalescerBatchAborted}:
				default:
				}
			}
		}
	}()
	if c.testWaveHook != nil {
		c.testWaveHook(1)
	}
	matched, modified, err := runMongoUpdateOne(req.col, req.item)
	observedInFlight := int(c.inFlight.Load())
	completeMongoUpdateCoalescerRequest(&req, mongoUpdateCoalescerResult{matched: matched, modified: modified, err: err})
	return observedInFlight
}

func (c *mongoUpdateCoalescer) runHotWorkerBatch(batch []mongoUpdateCoalescerRequest) int {
	c.workerBatches.Add(1)
	c.lastWaveInFlight = 0
	batchDone := false
	defer func() {
		if r := recover(); r != nil && !batchDone {
			abortRes := mongoUpdateCoalescerResult{err: errMongoUpdateCoalescerBatchAborted}
			for i := range batch {
				if !batch[i].completed && batch[i].done != nil {
					batch[i].completed = true
					select {
					case batch[i].done <- abortRes:
					default:
					}
				}
			}
		}
		clear(batch)
		c.batchBuf = batch[:0]
	}()
	if c.testWaveHook != nil {
		c.testWaveHook(len(batch))
	}
	c.runBatch(batch)
	batchDone = true
	if c.lastWaveInFlight > 0 {
		return c.lastWaveInFlight
	}
	return int(c.inFlight.Load())
}

func (c *mongoUpdateCoalescer) lfPushLocked(req mongoUpdateCoalescerRequest) {
	if c.lfLen == len(c.lfQueue) {
		newCap := len(c.lfQueue) * 2
		if newCap < 16 {
			newCap = 16
		}
		grown := make([]mongoUpdateCoalescerRequest, newCap)
		if c.lfLen > 0 {
			n := copy(grown, c.lfQueue[c.lfHead:])
			if n < c.lfLen {
				copy(grown[n:], c.lfQueue[:c.lfLen-n])
			}
		}
		clear(c.lfQueue)
		c.lfQueue = grown
		c.lfHead = 0
	}
	tail := c.lfHead + c.lfLen
	if tail >= len(c.lfQueue) {
		tail -= len(c.lfQueue)
	}
	c.lfQueue[tail] = req
	c.lfLen++
}

func (c *mongoUpdateCoalescer) broadcastLFSpaceLocked() {
	if c.lfSpaceCh != nil {
		close(c.lfSpaceCh)
		c.lfSpaceCh = nil
	}
}

func (c *mongoUpdateCoalescer) lfPopFrontLocked() mongoUpdateCoalescerRequest {
	req := c.lfQueue[c.lfHead]
	c.lfQueue[c.lfHead] = mongoUpdateCoalescerRequest{}
	c.lfLen--
	if c.lfLen == 0 {
		c.lfHead = 0
		if len(c.lfQueue) > maxRetainedMongoUpdateLFQueueCap {
			c.lfQueue = nil
		}
	} else {
		c.lfHead++
		if c.lfHead == len(c.lfQueue) {
			c.lfHead = 0
		}
	}
	c.broadcastLFSpaceLocked()
	return req
}

func (c *mongoUpdateCoalescer) lfDrainIntoLocked(dst []mongoUpdateCoalescerRequest, limit int) []mongoUpdateCoalescerRequest {
	n := min(c.lfLen, limit)
	if n <= 0 {
		return dst
	}
	first := min(n, len(c.lfQueue)-c.lfHead)
	dst = append(dst, c.lfQueue[c.lfHead:c.lfHead+first]...)
	clear(c.lfQueue[c.lfHead : c.lfHead+first])
	rem := n - first
	if rem > 0 {
		dst = append(dst, c.lfQueue[:rem]...)
		clear(c.lfQueue[:rem])
	}
	c.lfLen -= n
	if c.lfLen == 0 {
		c.lfHead = 0
		if len(c.lfQueue) > maxRetainedMongoUpdateLFQueueCap {
			c.lfQueue = nil
		}
	} else {
		c.lfHead += n
		if c.lfHead >= len(c.lfQueue) {
			c.lfHead -= len(c.lfQueue)
		}
	}
	c.broadcastLFSpaceLocked()
	return dst
}

func (c *mongoUpdateCoalescer) closeDoneLocked() {
	if c.done != nil && !c.lfDoneClosed {
		c.lfDoneClosed = true
		close(c.done)
	}
}

func (c *mongoUpdateCoalescer) queuedLen() int {
	if c == nil {
		return 0
	}
	if c.useLeaderFollower {
		c.lfMu.Lock()
		n := c.lfLen
		c.lfMu.Unlock()
		return n
	}
	return len(c.requests)
}

func (c *mongoUpdateCoalescer) hasLeaderWork() bool {
	if c == nil || !c.useLeaderFollower {
		return false
	}
	c.lfMu.Lock()
	busy := c.lfInlineRunning || c.lfParallelRunning > 0 || c.lfWorkerBusy || c.lfLen > 0
	c.lfMu.Unlock()
	return busy
}

func (c *mongoUpdateCoalescer) activityCount() uint64 {
	if c == nil {
		return 0
	}
	return c.inlineExecs.Load() + c.workerBatches.Load()
}

func (c *mongoUpdateCoalescer) startIdleTimer() {
	if c == nil || c.idleTTL <= 0 {
		return
	}
	c.idleMu.Lock()
	defer c.idleMu.Unlock()
	if c.idleStopped {
		return
	}
	c.idleLastActivity = c.activityCount()
	c.idleTimerPending = true
	c.idleTimer = time.AfterFunc(c.idleTTL, c.onIdleTimer)
}

func (c *mongoUpdateCoalescer) closeIdleWaitLocked() {
	if c.idleWaitCh != nil {
		close(c.idleWaitCh)
		c.idleWaitCh = nil
	}
}

func (c *mongoUpdateCoalescer) onIdleTimer() {
	c.idleMu.Lock()
	if c.idleStopped {
		c.idleTimer = nil
		c.idleTimerPending = false
		c.closeIdleWaitLocked()
		c.idleMu.Unlock()
		return
	}
	c.idleMu.Unlock()

	shouldReschedule := false
	if c.inFlight.Load() > 0 || c.hasLeaderWork() {
		shouldReschedule = true
	} else {
		curActivity := c.activityCount()
		c.idleMu.Lock()
		changed := curActivity != c.idleLastActivity
		if changed {
			c.idleLastActivity = curActivity
		}
		c.idleMu.Unlock()
		if changed {
			shouldReschedule = true
		} else if !c.retireIdle() {
			shouldReschedule = true
		}
	}

	c.idleMu.Lock()
	if shouldReschedule && !c.idleStopped && c.idleTTL > 0 {
		c.idleTimer = time.AfterFunc(c.idleTTL, c.onIdleTimer)
	} else {
		c.idleTimer = nil
		c.idleTimerPending = false
		c.closeIdleWaitLocked()
	}
	c.idleMu.Unlock()
}

func (c *mongoUpdateCoalescer) stopIdleTimer(waitForCallback bool) {
	if c == nil {
		return
	}
	c.idleMu.Lock()
	c.idleStopped = true
	timer := c.idleTimer
	c.idleTimer = nil
	if timer != nil && timer.Stop() {
		c.idleTimerPending = false
		c.closeIdleWaitLocked()
	}
	var waitCh chan struct{}
	if waitForCallback && c.idleTimerPending {
		if c.idleWaitCh == nil {
			c.idleWaitCh = make(chan struct{})
		}
		waitCh = c.idleWaitCh
	}
	c.idleMu.Unlock()
	if waitCh != nil {
		<-waitCh
	}
}

func (c *mongoUpdateCoalescer) signalWake() {
	if c == nil || c.wakeCh == nil {
		return
	}
	select {
	case c.wakeCh <- struct{}{}:
	default:
	}
}

func (c *mongoUpdateCoalescer) waitForUpdateResult(done chan mongoUpdateCoalescerResult) mongoUpdateCoalescerResult {
	result, _ := c.waitForUpdateResultReceived(done)
	return result
}

func (c *mongoUpdateCoalescer) waitForUpdateResultReceived(done chan mongoUpdateCoalescerResult) (mongoUpdateCoalescerResult, bool) {
	select {
	case result := <-done:
		return result, true
	default:
	}
	if c == nil || c.done == nil {
		return <-done, true
	}
	select {
	case result := <-done:
		return result, true
	case <-c.done:
		select {
		case result := <-done:
			return result, true
		default:
			return mongoUpdateCoalescerResult{err: errors.New("mongo gateway update coalescer stopped before completing request")}, false
		}
	}
}

func (s *Server) mongoUpdateCoalescer(name string) *mongoUpdateCoalescer {
	if s == nil || s.UpdateCoalescingMaxBatch <= 1 || s.UpdateCoalescingMaxDelay < 0 {
		return nil
	}
	maxBatch := clampUpdateCoalescingMaxBatch(s.UpdateCoalescingMaxBatch)
	if maxBatch <= 1 {
		return nil
	}
	if s.closed.Load() {
		return nil
	}
	s.updateMu.RLock()
	if coalescer := s.updateCoalescers[name]; coalescer != nil {
		s.updateMu.RUnlock()
		return coalescer
	}
	s.updateMu.RUnlock()

	maxDelay := s.UpdateCoalescingMaxDelay
	idleTTL := s.UpdateCoalescingIdleTTL
	if idleTTL == 0 {
		idleTTL = defaultUpdateCoalescingIdleTTL
	}
	s.updateMu.Lock()
	defer s.updateMu.Unlock()
	if s.closed.Load() {
		return nil
	}
	if s.updateCoalescers == nil {
		s.updateCoalescers = make(map[string]*mongoUpdateCoalescer)
	}
	if coalescer := s.updateCoalescers[name]; coalescer != nil {
		return coalescer
	}
	maxQueueCap := maxBatch * 4
	if maxDelay == 0 {
		coalescer := &mongoUpdateCoalescer{
			maxDelay:          0,
			maxBatch:          maxBatch,
			maxQueueCap:       maxQueueCap,
			idleTTL:           idleTTL,
			useLeaderFollower: true,
			lfWakeCh:          make(chan struct{}, 1),
			stoppedCh:         make(chan struct{}),
			done:              make(chan struct{}),
			server:            s,
			name:              name,
		}
		s.updateCoalescers[name] = coalescer
		coalescer.startIdleTimer()
		return coalescer
	}
	coalescer := &mongoUpdateCoalescer{
		maxDelay:    maxDelay,
		maxBatch:    maxBatch,
		maxQueueCap: maxQueueCap,
		idleTTL:     idleTTL,
		requests:    make(chan mongoUpdateCoalescerRequest, maxQueueCap),
		wakeCh:      make(chan struct{}, 1),
		stoppedCh:   make(chan struct{}),
		done:        make(chan struct{}),
		server:      s,
		name:        name,
	}
	s.updateCoalescers[name] = coalescer
	go coalescer.run()
	return coalescer
}

func clampUpdateCoalescingMaxBatch(maxBatch int) int {
	if maxBatch > maxUpdateCoalescingBatch {
		return maxUpdateCoalescingBatch
	}
	return maxBatch
}

func (c *mongoUpdateCoalescer) enqueue(req mongoUpdateCoalescerRequest) bool {
	if c == nil {
		return false
	}
	for {
		c.enqueueMu.RLock()
		if c.stoppedFlag.Load() || c.requests == nil {
			c.enqueueMu.RUnlock()
			return false
		}
		requests := c.requests
		stoppedCh := c.stoppedCh
		select {
		case requests <- req:
			c.enqueueMu.RUnlock()
			c.signalWake()
			return true
		default:
		}
		c.enqueueMu.RUnlock()

		c.signalWake()
		select {
		case <-stoppedCh:
			return false
		case <-time.After(time.Millisecond):
		}
	}
}

func (c *mongoUpdateCoalescer) stop() {
	if c == nil {
		return
	}
	_ = c.closeRequests()
	if c.useLeaderFollower {
		c.stopIdleTimer(true)
	}
	if c.done != nil {
		<-c.done
	}
}

func (c *mongoUpdateCoalescer) closeRequests() bool {
	return c.closeRequestsMode(false)
}

func (c *mongoUpdateCoalescer) tryCloseIdleRequests() bool {
	return c.closeRequestsMode(true)
}

func (c *mongoUpdateCoalescer) closeRequestsMode(requireIdle bool) bool {
	c.enqueueMu.Lock()
	defer c.enqueueMu.Unlock()
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return false
	}
	if requireIdle && c.inFlight.Load() != 0 {
		c.mu.Unlock()
		return false
	}
	if c.useLeaderFollower {
		c.lfMu.Lock()
		if requireIdle && (c.inFlight.Load() != 0 || c.lfInlineRunning || c.lfParallelRunning > 0 || c.lfWorkerBusy || c.lfLen > 0) {
			c.lfMu.Unlock()
			c.mu.Unlock()
			return false
		}
		if c.stoppedCh == nil {
			c.stoppedCh = make(chan struct{})
		}
		c.stopped = true
		c.stoppedFlag.Store(true)
		close(c.stoppedCh)
		if c.requests != nil {
			close(c.requests)
		}
		c.lfStopped = true
		c.broadcastLFSpaceLocked()
		wakeWorker := c.lfWorkerStarted
		if !c.lfWorkerStarted && !c.lfInlineRunning && c.lfParallelRunning == 0 && c.lfLen == 0 {
			c.closeDoneLocked()
		}
		c.lfMu.Unlock()
		c.mu.Unlock()
		if wakeWorker {
			c.signalLFWake()
		}
		return true
	}
	if c.stoppedCh == nil {
		c.stoppedCh = make(chan struct{})
	}
	c.stopped = true
	c.stoppedFlag.Store(true)
	close(c.stoppedCh)
	if c.requests != nil {
		close(c.requests)
	}
	c.mu.Unlock()
	return true
}

func (c *mongoUpdateCoalescer) retireIdle() bool {
	if c == nil {
		return false
	}
	if (c.inFlight.Load() > 0 || c.hasLeaderWork()) && !c.isStopped() {
		return false
	}
	stopped := false
	if c.server != nil {
		c.server.updateMu.Lock()
		if c.server.updateCoalescers != nil && c.server.updateCoalescers[c.name] == c {
			if c.tryCloseIdleRequests() {
				stopped = true
				delete(c.server.updateCoalescers, c.name)
			}
		}
		c.server.updateMu.Unlock()
	} else {
		stopped = c.tryCloseIdleRequests()
	}
	if !stopped {
		if c.isStopped() {
			if c.useLeaderFollower {
				c.stopIdleTimer(false)
				return true
			}
			c.execMu.Lock()
			c.drainRequestsDirect()
			c.execMu.Unlock()
			return true
		}
		return false
	}
	if c.useLeaderFollower {
		c.stopIdleTimer(false)
		if c.done != nil {
			<-c.done
		}
		return true
	}
	c.execMu.Lock()
	c.drainRequestsDirect()
	c.execMu.Unlock()
	return true
}

func (c *mongoUpdateCoalescer) isStopped() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stopped
}

func (c *mongoUpdateCoalescer) markStopped() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.stopped = true
	c.stoppedFlag.Store(true)
	if c.useLeaderFollower {
		c.lfMu.Lock()
		c.lfStopped = true
		c.broadcastLFSpaceLocked()
		c.lfMu.Unlock()
	}
	c.mu.Unlock()
}

func (c *mongoUpdateCoalescer) drainRequestsDirect() {
	if c.requests == nil {
		return
	}
	for req := range c.requests {
		runMongoUpdateCoalescerSequential([]mongoUpdateCoalescerRequest{req})
	}
}

func (c *mongoUpdateCoalescer) run() {
	if c.useLeaderFollower {
		c.runHotWorker()
		return
	}
	defer func() {
		c.markStopped()
		if c.done != nil {
			close(c.done)
		}
	}()
	var idle <-chan time.Time
	var timer *time.Timer
	if c.idleTTL > 0 {
		timer = time.NewTimer(c.idleTTL)
		idle = timer.C
		defer timer.Stop()
	}
	resetIdle := func() {
		if timer == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(c.idleTTL)
	}
	if c.wakeCh == nil {
		for {
			select {
			case first, ok := <-c.requests:
				if !ok {
					return
				}
				c.execMu.Lock()
				c.runBatchStartingWith(first)
				c.execMu.Unlock()
				resetIdle()
			case <-idle:
				if c.inFlight.Load() > 0 {
					resetIdle()
					continue
				}
				if c.retireIdle() {
					return
				}
				resetIdle()
			case <-c.stoppedCh:
				c.execMu.Lock()
				c.drainRequestsDirect()
				c.execMu.Unlock()
				return
			}
		}
	}
	for {
		select {
		case <-c.wakeCh:
			c.execMu.Lock()
			ranAny := false
		drain:
			for {
				select {
				case first, ok := <-c.requests:
					if !ok {
						c.execMu.Unlock()
						return
					}
					c.runBatchStartingWith(first)
					ranAny = true
					if c.stoppedFlag.Load() {
						c.drainRequestsDirect()
						c.execMu.Unlock()
						return
					}
				default:
					break drain
				}
			}
			c.execMu.Unlock()
			if ranAny {
				resetIdle()
			}
			if len(c.requests) > 0 {
				c.signalWake()
			}
		case <-idle:
			if c.inFlight.Load() > 0 {
				resetIdle()
				continue
			}
			if c.retireIdle() {
				return
			}
			resetIdle()
		case <-c.stoppedCh:
			c.execMu.Lock()
			c.drainRequestsDirect()
			c.execMu.Unlock()
			return
		}
	}
}

func (c *mongoUpdateCoalescer) runBatchStartingWith(first mongoUpdateCoalescerRequest) {
	c.workerBatches.Add(1)
	if cap(c.batchBuf) == 0 {
		initCap := max(1, min(c.maxBatch, 32))
		c.batchBuf = make([]mongoUpdateCoalescerRequest, 0, initCap)
	}
	batch := append(c.batchBuf[:0], first)
	if c.maxDelay > 0 {
		timer := time.NewTimer(c.maxDelay)
	collect:
		for len(batch) < c.maxBatch {
			select {
			case req, ok := <-c.requests:
				if !ok {
					break collect
				}
				batch = append(batch, req)
			case <-timer.C:
				break collect
			case <-c.stoppedCh:
				break collect
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}
	for len(batch) < c.maxBatch {
		select {
		case req, ok := <-c.requests:
			if !ok {
				goto drained
			}
			batch = append(batch, req)
		case <-c.stoppedCh:
			goto drained
		default:
			goto drained
		}
	}
drained:
	c.runBatch(batch)
	clear(batch)
	c.batchBuf = batch[:0]
}

func (c *mongoUpdateCoalescer) runBatch(batch []mongoUpdateCoalescerRequest) {
	batch = filterExpiredMongoUpdateCoalescerRequests(batch)
	if len(batch) == 0 {
		return
	}
	if len(batch) == 1 ||
		c.hasDuplicateKeys(batch) ||
		!mongoUpdateCoalescerUsesSingleCollection(batch) {
		runMongoUpdateCoalescerSequential(batch)
		return
	}
	canBatch, canBSONSet := mongoUpdateCoalescerBatchCapabilities(batch)
	if !canBatch {
		runMongoUpdateCoalescerSequential(batch)
		return
	}
	var journalVal standaloneOperationJournalOutcome
	var journal *standaloneOperationJournalOutcome
	for i := range batch {
		if batch[i].item.budget != nil && batch[i].item.budget.journal != nil {
			journal = &journalVal
			break
		}
	}
	var (
		results []collections.UpdateBatchResult
		batched bool
		err     error
	)
	if canBSONSet {
		var inlineItems [32]collections.BSONSetUpdateBatchItem
		var items []collections.BSONSetUpdateBatchItem
		if len(batch) <= len(inlineItems) {
			items = inlineItems[:len(batch)]
		} else {
			if cap(c.bsonItemsBuf) < len(batch) {
				c.bsonItemsBuf = make([]collections.BSONSetUpdateBatchItem, len(batch))
			}
			items = c.bsonItemsBuf[:len(batch)]
			defer clear(items)
		}
		for i := range batch {
			items[i] = collections.BSONSetUpdateBatchItem{
				DocumentID: batch[i].item.key,
				Fields:     batch[i].item.bsonSetFields,
				Spec:       batch[i].item.bsonSetSpec,
			}
		}
		if budget := batch[0].item.budget; budget != nil {
			if budget.beforeNativeUpdateBatchHook != nil {
				budget.beforeNativeUpdateBatchHook()
			}
			if err = budget.checkDeadline(); err != nil {
				results, batched = nil, false
			}
		}
		if err == nil {
			if journal != nil {
				var completion backenddb.NativeJournalCompletion
				results, batched, completion, err = batch[0].col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChangesWithJournalReceipt(items)
				journal.completion, journal.err = completion, err
			} else {
				results, batched, err = batch[0].col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(items)
			}
		}
	} else {
		if cap(c.updatesBuf) < len(batch) {
			c.updatesBuf = make([]mongoUpdateItem, len(batch))
		}
		updates := c.updatesBuf[:len(batch)]
		for i := range batch {
			updates[i] = batch[i].item
		}
		defer clear(updates)
		results, batched, err = runMongoUpdateBatchResultsWithJournal(batch[0].col, updates, journal)
	}
	c.lastWaveInFlight = int(c.inFlight.Load())
	installed := batched && journal != nil && journal.completion.Installed()
	if err != nil && !installed && ((journal != nil && journal.completion.Selected()) || errors.Is(err, collections.ErrCommitAmbiguous)) {
		for i := range batch {
			if journal != nil && batch[i].item.budget != nil && batch[i].item.budget.journal != nil {
				batch[i].item.budget.journal.completion = journal.completion.WithoutSuccess()
				batch[i].item.budget.journal.err = err
			}
		}
		completeMongoUpdateCoalescerBatch(batch, mongoUpdateCoalescerResult{err: err})
		return
	}
	if !batched {
		runMongoUpdateCoalescerSequential(batch)
		return
	}
	if err != nil && !installed {
		if index, ok := collectionUpdateBatchErrorIndex(err); ok && index >= 0 && index < len(batch) {
			completeMongoUpdateCoalescerBatchExcept(batch, index)
			completeMongoUpdateCoalescerRequest(&batch[index], mongoUpdateCoalescerResult{err: collectionUpdateBatchErrorForRequest(err, batch[index].item.index)})
			return
		}
		completeMongoUpdateCoalescerBatch(batch, mongoUpdateCoalescerResult{err: err})
		return
	}
	if len(results) != len(batch) {
		countErr := fmt.Errorf("mongo gateway update coalescer batch results=%d want %d", len(results), len(batch))
		if journal != nil && journal.completion.Selected() {
			for i := range batch {
				if batch[i].item.budget != nil && batch[i].item.budget.journal != nil {
					batch[i].item.budget.journal.completion = journal.completion.WithoutSuccess()
					batch[i].item.budget.journal.err = errors.Join(err, countErr)
				}
			}
		}
		completeMongoUpdateCoalescerBatch(batch, mongoUpdateCoalescerResult{err: countErr})
		return
	}
	for i := range batch {
		result := results[i]
		// An unchanged/missing neighbor never inherits another member's receipt.
		if journal != nil && result.Modified && batch[i].item.budget != nil && batch[i].item.budget.journal != nil {
			batch[i].item.budget.journal.completion = journal.completion
			batch[i].item.budget.journal.err = journal.err
		}
		completeMongoUpdateCoalescerRequest(&batch[i], mongoUpdateCoalescerResult{matched: result.Matched, modified: result.Modified})
	}
}

func completeMongoUpdateCoalescerRequest(req *mongoUpdateCoalescerRequest, result mongoUpdateCoalescerResult) {
	if req.completed || req.done == nil {
		return
	}
	req.completed = true
	req.done <- result
}

func filterExpiredMongoUpdateCoalescerRequests(batch []mongoUpdateCoalescerRequest) []mongoUpdateCoalescerRequest {
	kept := 0
	for i := range batch {
		if err := batch[i].item.budget.checkDeadline(); err != nil {
			completeMongoUpdateCoalescerRequest(&batch[i], mongoUpdateCoalescerResult{err: err})
			continue
		}
		if kept != i {
			batch[kept] = batch[i]
			batch[i] = mongoUpdateCoalescerRequest{completed: true}
		}
		kept++
	}
	return batch[:kept]
}

func completeMongoUpdateCoalescerBatch(batch []mongoUpdateCoalescerRequest, result mongoUpdateCoalescerResult) {
	for i := range batch {
		completeMongoUpdateCoalescerRequest(&batch[i], result)
	}
}

func completeMongoUpdateCoalescerBatchExcept(batch []mongoUpdateCoalescerRequest, skip int) {
	for i := range batch {
		if i == skip {
			continue
		}
		if err := batch[i].item.budget.checkDeadline(); err != nil {
			completeMongoUpdateCoalescerRequest(&batch[i], mongoUpdateCoalescerResult{err: err})
			continue
		}
		matched, modified, err := runMongoUpdateOne(batch[i].col, batch[i].item)
		completeMongoUpdateCoalescerRequest(&batch[i], mongoUpdateCoalescerResult{matched: matched, modified: modified, err: err})
	}
}

func collectionUpdateBatchErrorIndex(err error) (int, bool) {
	if err == nil {
		return 0, false
	}
	var itemErr *collections.UpdateBatchItemError
	if errors.As(err, &itemErr) {
		return itemErr.Index, true
	}
	return 0, false
}

func collectionUpdateBatchErrorForRequest(err error, updateIndex int) error {
	var itemErr *collections.UpdateBatchItemError
	if errors.As(err, &itemErr) {
		return mongoUpdateErrorWithIndex(updateIndex, itemErr.Err)
	}
	return err
}

func (c *mongoUpdateCoalescer) hasDuplicateKeys(batch []mongoUpdateCoalescerRequest) bool {
	if len(batch) <= 16 {
		for i := 1; i < len(batch); i++ {
			k := batch[i].item.key
			for j := 0; j < i; j++ {
				if bytes.Equal(batch[j].item.key, k) {
					return true
				}
			}
		}
		return false
	}
	if c.dupSeen == nil {
		c.dupSeen = make(map[string]struct{}, len(batch))
	} else {
		clear(c.dupSeen)
	}
	for i := range batch {
		key := string(batch[i].item.key)
		if _, ok := c.dupSeen[key]; ok {
			return true
		}
		c.dupSeen[key] = struct{}{}
	}
	return false
}

func mongoUpdateCoalescerHasDuplicateKeys(batch []mongoUpdateCoalescerRequest) bool {
	seen := make(map[string]struct{}, len(batch))
	for i := range batch {
		key := string(batch[i].item.key)
		if _, ok := seen[key]; ok {
			return true
		}
		seen[key] = struct{}{}
	}
	return false
}

func mongoUpdateCoalescerUsesSingleCollection(batch []mongoUpdateCoalescerRequest) bool {
	if len(batch) == 0 {
		return true
	}
	col := batch[0].col
	if col == nil {
		return false
	}
	for i := 1; i < len(batch); i++ {
		if batch[i].col != col && !col.SameCachedCatalog(batch[i].col) {
			return false
		}
	}
	return true
}

func mongoUpdateCoalescerBatchCapabilities(batch []mongoUpdateCoalescerRequest) (canBatch, canBSONSet bool) {
	if len(batch) == 0 || batch[0].col == nil {
		return false, false
	}
	var format collections.DocumentFormat
	canBatch = true
	batch[0].col.WithMetaView(func(meta *collections.CollectionMeta) {
		format = meta.Options.DocumentFormat
		if format == collections.DocumentFormatDefault {
			format = collections.DocumentFormatJSON
		}
		for i := range batch {
			if !mongoUpdateCanUseBatchMetaPtr(meta, batch[i].item) {
				canBatch = false
				return
			}
		}
	})
	if !canBatch {
		return false, false
	}
	if format != collections.DocumentFormatBSON {
		return true, false
	}
	for i := range batch {
		if !batch[i].item.exactID || !batch[i].item.bsonSetFieldsOK || mongoUpdateItemNeedsNestingValidation(batch[i].item) {
			return true, false
		}
	}
	return true, true
}

func mongoUpdateCoalescerBatchCanUseBatch(batch []mongoUpdateCoalescerRequest) bool {
	canBatch, _ := mongoUpdateCoalescerBatchCapabilities(batch)
	return canBatch
}

func runMongoUpdateCoalescerSequential(batch []mongoUpdateCoalescerRequest) {
	for i := range batch {
		if err := batch[i].item.budget.checkDeadline(); err != nil {
			completeMongoUpdateCoalescerRequest(&batch[i], mongoUpdateCoalescerResult{err: err})
			continue
		}
		matched, modified, err := runMongoUpdateOne(batch[i].col, batch[i].item)
		completeMongoUpdateCoalescerRequest(&batch[i], mongoUpdateCoalescerResult{matched: matched, modified: modified, err: err})
	}
}

func mongoUpdateItemsBatchCapabilities(col *collections.Collection, updates []mongoUpdateItem) (canBatch, canBSONSet bool) {
	if col == nil {
		return false, false
	}
	var format collections.DocumentFormat
	canBatch = true
	col.WithMetaView(func(meta *collections.CollectionMeta) {
		format = meta.Options.DocumentFormat
		if format == collections.DocumentFormatDefault {
			format = collections.DocumentFormatJSON
		}
		for _, update := range updates {
			if !mongoUpdateCanUseBatchMetaPtr(meta, update) {
				canBatch = false
				return
			}
		}
	})
	if !canBatch {
		return false, false
	}
	if format != collections.DocumentFormatBSON {
		return true, false
	}
	for _, update := range updates {
		if !update.exactID || !update.bsonSetFieldsOK || mongoUpdateItemNeedsNestingValidation(update) {
			return true, false
		}
	}
	return true, true
}

func mongoUpdateItemsCanUseBatch(col *collections.Collection, updates []mongoUpdateItem) bool {
	canBatch, _ := mongoUpdateItemsBatchCapabilities(col, updates)
	return canBatch
}

func mongoUpdateCanUseBatch(col *collections.Collection, update mongoUpdateItem) bool {
	if col == nil {
		return false
	}
	ok := false
	col.WithMetaView(func(meta *collections.CollectionMeta) {
		ok = mongoUpdateCanUseBatchMetaPtr(meta, update)
	})
	return ok
}

func mongoUpdateItemsCanUseBSONSet(col *collections.Collection, updates []mongoUpdateItem) bool {
	if col == nil || normalizedMongoUpdateDocumentFormat(col) != collections.DocumentFormatBSON {
		return false
	}
	for _, update := range updates {
		if !update.exactID || !update.bsonSetFieldsOK || mongoUpdateItemNeedsNestingValidation(update) {
			return false
		}
	}
	return true
}

func mongoUpdateCanUseBSONSet(col *collections.Collection, update mongoUpdateItem) bool {
	return col != nil && update.exactID && !update.upsert && normalizedMongoUpdateDocumentFormat(col) == collections.DocumentFormatBSON && update.bsonSetFieldsOK && !mongoUpdateItemNeedsNestingValidation(update)
}

func mongoUpdateItemNeedsNestingValidation(update mongoUpdateItem) bool {
	if update.bsonSetNestingChecked {
		return update.bsonSetNeedsNesting
	}
	return mongoBSONSetFieldsNeedNestingValidation(update.bsonSetFields)
}

func mongoBSONSetFieldsNeedNestingValidation(fields []collections.BSONSetField) bool {
	for _, field := range fields {
		if !mongoBSONSetFieldFitsResultNesting(field.Value) {
			return true
		}
	}
	return false
}

// mongoBSONSetFieldFitsResultNesting accounts for the document root added by
// the structured BSON-set path without routing ordinary shallow containers.
func mongoBSONSetFieldFitsResultNesting(value bson.RawValue) bool {
	if _, container := mongoMutationDecodeContainer(value); !container {
		return true
	}
	index, doc := bsoncore.AppendDocumentStart(nil)
	doc = bsoncore.AppendValueElement(doc, "v", bsoncore.Value{Type: bsoncore.Type(value.Type), Data: value.Value})
	doc, _ = bsoncore.AppendDocumentEnd(doc, index)
	return validateMongoMutationRawNesting(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: doc}) == nil
}

func normalizedMongoUpdateDocumentFormat(col *collections.Collection) collections.DocumentFormat {
	if col == nil {
		return collections.DocumentFormatDefault
	}
	format := collections.DocumentFormatDefault
	col.WithMetaView(func(meta *collections.CollectionMeta) {
		format = meta.Options.DocumentFormat
	})
	if format == collections.DocumentFormatDefault {
		return collections.DocumentFormatJSON
	}
	return format
}

func mongoUpdateCanUseBatchMeta(meta collections.CollectionMeta, update mongoUpdateItem) bool {
	return mongoUpdateCanUseBatchMetaPtr(&meta, update)
}

func mongoUpdateCanUseBatchMetaPtr(meta *collections.CollectionMeta, update mongoUpdateItem) bool {
	if meta == nil || !update.exactID || update.upsert {
		return false
	}
	format := meta.Options.DocumentFormat
	if format == collections.DocumentFormatDefault {
		format = collections.DocumentFormatJSON
	}
	if format == collections.DocumentFormatBSON {
		if !update.bsonSetFieldsOK {
			return false
		}
	} else if !update.setFieldsOK {
		return false
	}
	return !mongoUpdateSetFieldsTouchSecondaryUniqueIndexMetaPtr(meta, update)
}

func mongoUpdateSetFieldsTouchTopLevel(update mongoUpdateItem, topLevel string) bool {
	if len(update.bsonSetFields) != 0 {
		for i := range update.bsonSetFields {
			fieldTop, _, _ := strings.Cut(update.bsonSetFields[i].Key, ".")
			if fieldTop == topLevel {
				return true
			}
		}
		return false
	}
	for field := range update.setFields {
		fieldTop, _, _ := strings.Cut(field, ".")
		if fieldTop == topLevel {
			return true
		}
	}
	return false
}

func mongoUpdateSetFieldsTouchSecondaryUniqueIndexMeta(meta collections.CollectionMeta, update mongoUpdateItem) bool {
	return mongoUpdateSetFieldsTouchSecondaryUniqueIndexMetaPtr(&meta, update)
}

func mongoUpdateSetFieldsTouchSecondaryUniqueIndexMetaPtr(meta *collections.CollectionMeta, update mongoUpdateItem) bool {
	if meta == nil || (len(update.bsonSetFields) == 0 && update.setFields == nil) {
		return true
	}
	for _, idx := range meta.Indexes {
		if !idx.Unique {
			continue
		}
		if len(idx.Components) == 0 {
			// Legacy indexes keep their compact Field-only metadata.
			topLevel, _, _ := strings.Cut(idx.Field, ".")
			if mongoUpdateSetFieldsTouchTopLevel(update, topLevel) {
				return true
			}
			continue
		}
		for _, component := range idx.Components {
			topLevel, _, _ := strings.Cut(component.Field, ".")
			if mongoUpdateSetFieldsTouchTopLevel(update, topLevel) {
				return true
			}
		}
	}
	return false
}

func mongoSetUpdateFields(updateDoc wire.Document) (map[string]struct{}, []collections.BSONSetField, bool) {
	updateElements, err := bson.Raw(updateDoc).Elements()
	if err != nil || len(updateElements) != 1 {
		return nil, nil, false
	}
	operator, err := updateElements[0].KeyErr()
	if err != nil || operator != "$set" {
		return nil, nil, false
	}
	setDoc, ok := updateElements[0].Value().DocumentOK()
	if !ok {
		return nil, nil, false
	}
	sets, order, err := parseSetDocument(setDoc)
	if err != nil {
		return nil, nil, false
	}
	out := make(map[string]struct{}, len(order))
	fields := make([]collections.BSONSetField, 0, len(order))
	for _, field := range order {
		out[field] = struct{}{}
		fields = append(fields, collections.BSONSetField{
			Key:   field,
			Value: sets[field],
		})
	}
	return out, fields, true
}

func mongoBSONSetUpdateFields(updateDoc wire.Document) ([]collections.BSONSetField, map[string]struct{}, bool) {
	updateElements, err := bson.Raw(updateDoc).Elements()
	if err != nil || len(updateElements) != 1 {
		return nil, nil, false
	}
	operator, err := updateElements[0].KeyErr()
	if err != nil || operator != "$set" {
		return nil, nil, false
	}
	setDoc, ok := updateElements[0].Value().DocumentOK()
	if !ok {
		return nil, nil, false
	}
	sets, order, err := parseBSONSetDocument(setDoc)
	if err != nil {
		return nil, nil, false
	}
	fields := make([]collections.BSONSetField, 0, len(order))
	fieldNames := make(map[string]struct{}, len(order))
	for _, field := range order {
		fieldNames[field] = struct{}{}
		fields = append(fields, collections.BSONSetField{
			Key:   field,
			Value: sets[field],
		})
	}
	return fields, fieldNames, true
}

func (s *Server) deleteResponse(ctx context.Context, command wire.Document, sequences []wire.DocumentSequence) (wire.Document, error) {
	if provider, ok := s.clusterRoutedCRUDProvider(); ok {
		return s.clusterRoutedDeleteResponse(ctx, provider, command, sequences)
	}
	if s.clusterSubmitterConfigured() {
		return s.clusterDeleteResponse(ctx, command, sequences)
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	if doc, rejected, err := rejectTransactionalCommand(command, "delete"); rejected {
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
	name, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	deletes, err := commandDocuments(command, sequences, "deletes")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	ordered, _, err := mongoCommandOrdered(command)
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if len(deletes) > defaultMaxWriteBatchSize {
		return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway delete exceeds maxWriteBatchSize %d", defaultMaxWriteBatchSize))
	}
	// OP_MSG MaxMessageLength bounds BSON bytes before dispatch; this cap bounds
	// per-spec result/error bookkeeping independently of command byte size.
	parsed := make([]mongoDeleteItem, len(deletes))
	budget, err := s.newMongoWriteBudgetForCommand(ctx, command)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	for i, deleteItem := range deletes {
		item, parseErr := parseMongoDeleteItem(i, deleteItem)
		if parseErr != nil {
			return mongoUpdateParseCommandError(parseErr)
		}
		parsed[i] = item
		parsed[i].budget = budget
	}
	if err := budget.ensureMinimumResponse(); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}

	col, err := s.openCollectionForMutation(name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return marshalDeleteResponse(0)
		}
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}

	var deleted int32
	writeErrors := make([]mongoWriteError, 0)
	for _, item := range parsed {
		count, runErr := s.runMongoDeleteItem(col, item)
		if runErr != nil {
			if errors.Is(runErr, collections.ErrCommitAmbiguous) {
				return mongoCommitAmbiguousCommandError(runErr)
			}
			deleted += count
			if reserveErr := item.budget.reserveError(); reserveErr != nil {
				if terminalErr := item.budget.reserveTerminalError(); terminalErr != nil {
					return nil, terminalErr
				}
				writeErrors = append(writeErrors, mongoWriteError{index: item.index, err: reserveErr})
				return marshalDeleteResponseWithWriteErrors(deleted, writeErrors)
			}
			writeErrors = append(writeErrors, mongoWriteError{index: item.index, err: runErr})
			if ordered {
				break
			}
			continue
		}
		deleted += count
	}
	return marshalDeleteResponseWithWriteErrors(deleted, writeErrors)
}

type mongoDeleteItem struct {
	index   int
	plan    findPlan
	limit   int32
	exactID bool
	key     []byte
	budget  *mongoWriteBudget
}

func parseMongoDeleteItem(index int, deleteItem wire.Document) (mongoDeleteItem, error) {
	for _, option := range []string{"collation", "hint"} {
		if !bson.Raw(deleteItem).Lookup(option).IsZero() {
			return mongoDeleteItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("deletes[%d]: Mongo gateway delete does not support %s", index, option)}
		}
	}
	filter, err := requiredDocumentField(deleteItem, "q")
	if err != nil {
		return mongoDeleteItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("deletes[%d]: %v", index, err)}
	}
	plan, err := parseFindPlan(nil, filter)
	if err != nil {
		return mongoDeleteItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("deletes[%d]: %v", index, err)}
	}
	if err := validateMongoWritePlan(plan); err != nil {
		return mongoDeleteItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("deletes[%d]: %v", index, err)}
	}
	limit, limitSet, err := optionalInt32FieldWithPresence(deleteItem, "limit")
	if err != nil {
		return mongoDeleteItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("deletes[%d]: %v", index, err)}
	}
	if !limitSet {
		return mongoDeleteItem{}, mongoUpdateParseError{code: commandCodeFailedToParse, codeName: "FailedToParse", message: fmt.Sprintf("deletes[%d]: Mongo command missing \"limit\"", index)}
	}
	if limit != 0 && limit != 1 {
		return mongoDeleteItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("deletes[%d]: Mongo gateway delete limit must be 0 or 1", index)}
	}
	item := mongoDeleteItem{index: index, plan: plan, limit: limit}
	if id, exact := simplePrimaryEqualityFindValue(plan); exact {
		key, err := encodePrimaryKey(id)
		if err != nil {
			return mongoDeleteItem{}, mongoUpdateParseError{code: commandCodeBadValue, codeName: "BadValue", message: fmt.Sprintf("deletes[%d]: %v", index, err)}
		}
		item.exactID, item.key = true, key
	}
	return item, nil
}

func (s *Server) runMongoDeleteItem(col *collections.Collection, item mongoDeleteItem) (int32, error) {
	if item.exactID {
		if err := item.budget.reserveTarget(); err != nil {
			return 0, err
		}
		deleted, err := col.DeleteDocument(item.key)
		return boolToInt32(deleted), err
	}
	if item.limit == 0 {
		return s.deleteMongoFilterMany(col, item.plan, item.budget)
	}
	deleted, err := s.deleteMongoFilterOneWithBudget(col, item.plan, item.budget)
	return boolToInt32(deleted), err
}

func (s *Server) listCollectionsResponse(command wire.Document, cursorOwner int64) (wire.Document, error) {
	if doc, rejected, err := rejectUnsupportedReadConcern(command); rejected {
		return doc, err
	}
	if doc, err, rejected := s.rejectClusterRoutedLocalMetadataRead("listCollections"); rejected {
		return doc, err
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if err := validateMongoDatabaseName(db); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	nameOnly, err := optionalBoolField(command, "nameOnly")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	filter, err := commandOptionalDocument(command, "filter")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	nameFilter, err := collectionNameFilter(filter)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}

	metas, err := s.Collections.ListCollections()
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	prefix := db + "."
	firstBatch := bson.A{}
	for _, meta := range metas {
		collectionName, ok := strings.CutPrefix(meta.Name, prefix)
		if !ok {
			continue
		}
		if nameFilter != "" && collectionName != nameFilter {
			continue
		}
		if s.authenticationRequired() && !s.authorizedResource(cursorOwner, db, collectionName, authorizationMetadataRead) {
			continue
		}
		firstBatch = append(firstBatch, mongoCollectionDocument(collectionName, nameOnly))
	}
	return marshalCursorResponse(db, "$cmd.listCollections", firstBatch)
}

func (s *Server) listDatabasesResponse(command wire.Document, cursorOwner int64) (wire.Document, error) {
	if doc, rejected, err := rejectUnsupportedReadConcern(command); rejected {
		return doc, err
	}
	if doc, err, rejected := s.rejectClusterRoutedLocalMetadataRead("listDatabases"); rejected {
		return doc, err
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	filter, err := commandOptionalDocument(command, "filter")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	nameFilter, err := databaseNameFilter(filter)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}

	metas, err := s.Collections.ListCollections()
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	names := make(map[string]struct{})
	for _, meta := range metas {
		db, _, ok := strings.Cut(meta.Name, ".")
		if !ok || db == "" {
			continue
		}
		if nameFilter != "" && db != nameFilter {
			continue
		}
		if s.authenticationRequired() && !s.authorizedResource(cursorOwner, db, "", authorizationListDatabases) {
			continue
		}
		names[db] = struct{}{}
	}
	ordered := make([]string, 0, len(names))
	for name := range names {
		ordered = append(ordered, name)
	}
	sort.Strings(ordered)

	databases := make(bson.A, 0, len(ordered))
	for _, name := range ordered {
		databases = append(databases, bson.D{
			{Key: "name", Value: name},
			{Key: "sizeOnDisk", Value: int64(0)},
			{Key: "empty", Value: false},
		})
	}
	return marshalDocument(bson.D{
		{Key: "ok", Value: 1.0},
		{Key: "databases", Value: databases},
		{Key: "totalSize", Value: int64(0)},
		{Key: "totalSizeMb", Value: int64(0)},
	})
}

func (s *Server) createCollectionResponse(ctx context.Context, command wire.Document) (wire.Document, error) {
	if s.clusterSubmitterConfigured() {
		return s.clusterCreateCollectionResponse(ctx, command)
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	if doc, rejected, err := rejectTransactionalCommand(command, "create"); rejected {
		return doc, err
	}
	collection, err := commandString(command, "create")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	name, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if err := validateCreateCollectionCommand(command); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if _, err := s.Collections.OpenCollection(name); err == nil {
		return marshalDocument(bson.D{
			{Key: "ok", Value: 1.0},
			{Key: "note", Value: "TreeDB Mongo gateway treats duplicate create as idempotent success"},
		})
	} else if !errors.Is(err, collections.ErrCollectionNotFound) {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if _, err := s.Collections.CreateCollection(s.defaultCollectionMeta(name)); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	s.invalidateCollectionCache(name)
	return marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
}

func validateCreateCollectionCommand(command wire.Document) error {
	capped, err := optionalBoolField(command, "capped")
	if err != nil {
		return err
	}
	if capped {
		return errors.New("Mongo gateway create does not support capped collections")
	}
	elements, err := bson.Raw(command).Elements()
	if err != nil {
		return err
	}
	for _, elem := range elements {
		key, err := elem.KeyErr()
		if err != nil {
			return err
		}
		if key == "create" || isMongoCommandMetadataField(key) {
			continue
		}
		switch key {
		case "capped":
		default:
			return fmt.Errorf("Mongo gateway create does not support option %q", key)
		}
	}
	return nil
}

func isMongoCommandMetadataField(key string) bool {
	switch key {
	case "$db", "$clusterTime", "$readPreference", "lsid", "comment", "writeConcern", "readConcern", "readPreference", "maxTimeMS", "apiVersion", "apiStrict", "apiDeprecationErrors":
		return true
	default:
		return false
	}
}

func endSessionsResponse(command wire.Document) (wire.Document, error) {
	if err := validateEndSessionsCommand(command); err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	return marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
}

func validateEndSessionsCommand(command wire.Document) error {
	sessions, err := commandDocumentArray(command, "endSessions")
	if err != nil {
		return err
	}
	for i, session := range sessions {
		id := bson.Raw(session).Lookup("id")
		if id.IsZero() {
			return fmt.Errorf("Mongo command field \"endSessions[%d].id\" is required", i)
		}
		subtype, data, ok := id.BinaryOK()
		if !ok {
			return fmt.Errorf("Mongo command field \"endSessions[%d].id\" must be binary UUID subtype 4", i)
		}
		if subtype != 4 || len(data) != 16 {
			return fmt.Errorf("Mongo command field \"endSessions[%d].id\" must be binary UUID subtype 4 with 16 bytes", i)
		}
	}
	return nil
}

func rejectTransactionalCommand(command wire.Document, commandName string) (wire.Document, bool, error) {
	raw := bson.Raw(command)
	hasTransactionMarker := !raw.Lookup("startTransaction").IsZero() || !raw.Lookup("autocommit").IsZero()
	hasRetryableWriteMarker := !raw.Lookup("txnNumber").IsZero()
	if !hasTransactionMarker && !hasRetryableWriteMarker {
		return nil, false, nil
	}
	// Single-statement retryable writes (lsid + txnNumber without transaction
	// markers) are supported on standalone write commands via Server.retryCache.
	if !hasTransactionMarker && hasRetryableWriteMarker && isRetryableWriteCommand(commandName) {
		if _, ok := extractRetryWriteKey(command); ok {
			return nil, false, nil
		}
	}
	doc, err := commandError(
		commandCodeBadValue,
		"BadValue",
		"Mongo gateway "+commandName+" does not support transactions or retryable writes",
	)
	return doc, true, err
}

func rejectUnsupportedReadConcern(command wire.Document) (wire.Document, bool, error) {
	if err := parseMongoReadConcern(command); err != nil {
		doc, docErr := mongoReadConcernCommandError(err)
		return doc, true, docErr
	}
	return nil, false, nil
}

type mongoReadConcernParseError struct {
	code     int32
	codeName string
	message  string
}

func (e mongoReadConcernParseError) Error() string {
	return e.message
}

func mongoReadConcernFailedToParse(format string, args ...any) error {
	return mongoReadConcernParseError{
		code:     commandCodeFailedToParse,
		codeName: "FailedToParse",
		message:  fmt.Sprintf(format, args...),
	}
}

func mongoReadConcernBadValue(format string, args ...any) error {
	return mongoReadConcernParseError{
		code:     commandCodeBadValue,
		codeName: "BadValue",
		message:  fmt.Sprintf(format, args...),
	}
}

func mongoReadConcernCommandError(err error) (wire.Document, error) {
	var parseErr mongoReadConcernParseError
	if errors.As(err, &parseErr) {
		return commandError(parseErr.code, parseErr.codeName, parseErr.message)
	}
	return commandError(commandCodeBadValue, "BadValue", err.Error())
}

func parseMongoReadConcern(command wire.Document) error {
	var first bson.RawValue
	seen, duplicate := false, false
	err := forEachBoundedBSONDocumentElement(bson.Raw(command), math.MaxInt, nil, func(elem bson.RawElement) error {
		if bsoncore.Element(elem).CompareKey([]byte("readConcern")) {
			if seen {
				duplicate = true
			} else {
				first, seen = elem.Value(), true
			}
		}
		return nil
	})
	if err != nil {
		// The bounded iterator is stricter about the document envelope than
		// Raw.Elements. Preserve the legacy acceptance and error precedence.
		return parseMongoReadConcernLegacy(command)
	}
	if seen {
		if err := parseMongoReadConcernValue(first); err != nil {
			return err
		}
	}
	if duplicate {
		return mongoReadConcernBadValue("Mongo command field \"readConcern\" is duplicated")
	}
	return nil
}

func parseMongoReadConcernLegacy(command wire.Document) error {
	elements, err := bson.Raw(command).Elements()
	if err != nil {
		return mongoReadConcernFailedToParse("Mongo command is malformed: %v", err)
	}
	seenReadConcern := false
	for _, elem := range elements {
		key, err := elem.KeyErr()
		if err != nil {
			return mongoReadConcernFailedToParse("Mongo command is malformed: %v", err)
		}
		if key != "readConcern" {
			continue
		}
		if seenReadConcern {
			return mongoReadConcernBadValue("Mongo command field \"readConcern\" is duplicated")
		}
		seenReadConcern = true
		if err := parseMongoReadConcernValue(elem.Value()); err != nil {
			return err
		}
	}
	return nil
}

func parseMongoReadConcernValue(value bson.RawValue) error {
	readConcern, ok := value.DocumentOK()
	if !ok {
		return mongoReadConcernFailedToParse("Mongo command field \"readConcern\" must be a document")
	}
	elements, err := readConcern.Elements()
	if err != nil {
		return mongoReadConcernFailedToParse("Mongo command field \"readConcern\" is malformed: %v", err)
	}
	seenLevel := false
	for _, elem := range elements {
		key, err := elem.KeyErr()
		if err != nil {
			return mongoReadConcernFailedToParse("Mongo command field \"readConcern\" is malformed: %v", err)
		}
		switch key {
		case "level":
			if seenLevel {
				return mongoReadConcernBadValue("Mongo readConcern field \"level\" is duplicated")
			}
			seenLevel = true
			level, ok := elem.Value().StringValueOK()
			if !ok {
				return mongoReadConcernFailedToParse("Mongo command field \"readConcern.level\" must be a string")
			}
			if !mongoReadConcernLevelIsLocalStale(level) {
				return mongoReadConcernBadValue("Mongo gateway readConcern level %q is not supported; only local-stale reads are supported", level)
			}
		case "afterClusterTime", "atClusterTime":
			return mongoReadConcernBadValue("Mongo gateway readConcern does not support %q", key)
		default:
			return mongoReadConcernBadValue("Mongo gateway readConcern does not support %q", key)
		}
	}
	return nil
}

func mongoReadConcernLevelIsLocalStale(level string) bool {
	switch level {
	case "local", "available":
		return true
	default:
		return false
	}
}

func (s *Server) createIndexesResponse(command wire.Document) (wire.Document, error) {
	if s.clusterSubmitterConfigured() {
		return mongoClusterUnsupportedIndexDDL()
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	if doc, rejected, err := rejectTransactionalCommand(command, "createIndexes"); rejected {
		return doc, err
	}
	collection, err := commandString(command, "createIndexes")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	name, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	indexDocs, err := commandDocumentArray(command, "indexes")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if len(indexDocs) == 0 {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway createIndexes requires at least one index")
	}
	scalarDefs := make([]collections.IndexDefinition, 0, len(indexDocs))
	var vectorDefs []collections.VectorIndexDefinition
	var textDefs []collections.TextIndexDefinition
	for i, indexDoc := range indexDocs {
		def, err := parseCreateIndexDefinition(indexDoc)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("indexes[%d]: %v", i, err))
		}
		if def.vector {
			vectorDefs = append(vectorDefs, def.vectorDef)
			continue
		}
		if def.text {
			textDefs = append(textDefs, def.textDef)
			continue
		}
		scalarDefs = append(scalarDefs, s.applyDefaultIndexOptions(def.scalarDef))
	}
	if len(vectorDefs) != 0 {
		if err := validateCreateIndexesRequestNamesAndPaths(scalarDefs, vectorDefs); err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
	}
	if err := validateCreateIndexesRequestDuplicates(scalarDefs, vectorDefs); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if err := validateCreateIndexesTextDuplicates(textDefs); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	scalarDefs = dedupeIdenticalIndexDefinitions(scalarDefs)
	vectorDefs = dedupeIdenticalVectorIndexDefinitions(vectorDefs)
	textDefs = dedupeIdenticalTextIndexDefinitions(textDefs)
	if err := validateCreateIndexesCrossKindNames(collections.CollectionMeta{}, scalarDefs, vectorDefs); err != nil {
		return commandError(commandCodeDuplicateKey, "DuplicateKey", err.Error())
	}
	if err := validateCreateIndexesTextCrossKindNames(collections.CollectionMeta{}, scalarDefs, vectorDefs, textDefs); err != nil {
		return commandError(commandCodeDuplicateKey, "DuplicateKey", err.Error())
	}

	createdAutomatically := false
	col, err := s.Collections.OpenCollection(name)
	if err != nil {
		if !errors.Is(err, collections.ErrCollectionNotFound) {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		meta := s.defaultCollectionMeta(name)
		for _, def := range scalarDefs {
			if def.ValueType == collections.IndexValueBSONOrderedV2 && meta.Options.DocumentFormat != collections.DocumentFormatBSON {
				return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway createIndexes index %q requires BSON document_format or explicit treedbValueType", def.Name))
			}
		}
		meta.Indexes = scalarDefs
		meta.VectorIndexes = vectorDefs
		meta.TextIndexes = textDefs
		created, err := s.Collections.CreateCollection(meta)
		if err != nil {
			// If another request created the collection after our miss, fall
			// through to the idempotent add-index path below.
			createErr := err
			col, err = s.Collections.OpenCollection(name)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", createErr.Error())
			}
		} else {
			s.invalidateCollectionCache(name)
			return marshalDocument(bson.D{
				{Key: "ok", Value: 1.0},
				{Key: "createdCollectionAutomatically", Value: true},
				{Key: "numIndexesBefore", Value: int32(1)},
				{Key: "numIndexesAfter", Value: int32(1 + len(created.Indexes) + len(created.VectorIndexes) + len(created.TextIndexes))},
			})
		}
	}
	if len(vectorDefs) != 0 {
		var meta collections.CollectionMeta
		var numBefore int32
		mutated := false
		code, codeName := commandCodeBadValue, "BadValue"
		err := col.WithVectorIndexDDL(vectorDefs, func(ddl *collections.CollectionIndexDDL) error {
			meta = ddl.Meta()
			numBefore = int32(1 + len(meta.Indexes) + len(meta.VectorIndexes) + len(meta.TextIndexes))
			if err := validateCreateIndexesCrossKindNames(meta, scalarDefs, vectorDefs); err != nil {
				code, codeName = commandCodeDuplicateKey, "DuplicateKey"
				return err
			}
			if err := validateCreateIndexesTextCrossKindNames(meta, scalarDefs, vectorDefs, textDefs); err != nil {
				code, codeName = commandCodeDuplicateKey, "DuplicateKey"
				return err
			}
			if err := validateCreateIndexesExistingVectorDefinitions(meta, vectorDefs); err != nil {
				return err
			}
			for _, def := range scalarDefs {
				if def.ValueType == collections.IndexValueBSONOrderedV2 && meta.Options.DocumentFormat != collections.DocumentFormatBSON {
					return fmt.Errorf("Mongo gateway createIndexes index %q requires BSON document_format or explicit treedbValueType", def.Name)
				}
				if existing, ok := findIndexDefinition(meta.Indexes, def.Name); ok && sameIndexDefinition(existing, def) {
					continue
				}
				next, err := ddl.CreateIndex(def)
				if err != nil {
					if collections.IsDuplicateKeyError(err) {
						code, codeName = commandCodeDuplicateKey, "DuplicateKey"
					}
					return err
				}
				meta = *next
				mutated = true
			}
			for _, def := range vectorDefs {
				if existing, ok := findVectorIndexDefinition(meta.VectorIndexes, def.Name); ok && sameVectorIndexDefinition(existing, def) {
					continue
				}
				next, err := ddl.CreateVectorIndex(def)
				if err != nil {
					return err
				}
				meta = *next
				mutated = true
			}
			return nil
		})
		if mutated {
			s.invalidateCollectionCache(name)
		}
		if err != nil {
			if errors.Is(err, collections.ErrIndexNameConflict) {
				code, codeName = commandCodeDuplicateKey, "DuplicateKey"
			}
			return commandError(code, codeName, err.Error())
		}
		for _, def := range textDefs {
			if existing, ok := findTextIndexDefinition(meta.TextIndexes, def.Name); ok && sameTextIndexDefinition(existing, def) {
				continue
			}
			next, _, err := col.CreateTextIndex(def)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			meta = *next
			s.invalidateCollectionCache(name)
		}
		return marshalDocument(bson.D{
			{Key: "ok", Value: 1.0},
			{Key: "createdCollectionAutomatically", Value: createdAutomatically},
			{Key: "numIndexesBefore", Value: numBefore},
			{Key: "numIndexesAfter", Value: int32(1 + len(meta.Indexes) + len(meta.VectorIndexes) + len(meta.TextIndexes))},
		})
	}
	s.invalidateCollectionCache(name)
	mutated := false
	defer func() {
		if mutated {
			s.invalidateCollectionCache(name)
		}
	}()
	numBefore := int32(1 + len(col.MetaView().Indexes) + len(col.MetaView().VectorIndexes) + len(col.MetaView().TextIndexes))
	meta := col.MetaView()
	if err := validateCreateIndexesCrossKindNames(meta, scalarDefs, vectorDefs); err != nil {
		return commandError(commandCodeDuplicateKey, "DuplicateKey", err.Error())
	}
	if err := validateCreateIndexesTextCrossKindNames(meta, scalarDefs, vectorDefs, textDefs); err != nil {
		return commandError(commandCodeDuplicateKey, "DuplicateKey", err.Error())
	}
	if err := validateCreateIndexesExistingVectorDefinitions(meta, vectorDefs); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	for _, def := range scalarDefs {
		if def.ValueType == collections.IndexValueBSONOrderedV2 && meta.Options.DocumentFormat != collections.DocumentFormatBSON {
			return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway createIndexes index %q requires BSON document_format or explicit treedbValueType", def.Name))
		}
		if existing, ok := findIndexDefinition(meta.Indexes, def.Name); ok && sameIndexDefinition(existing, def) {
			continue
		}
		next, err := col.CreateIndex(def)
		if err != nil {
			code, codeName := commandCodeBadValue, "BadValue"
			if collections.IsDuplicateKeyError(err) {
				code, codeName = commandCodeDuplicateKey, "DuplicateKey"
			}
			return commandError(code, codeName, err.Error())
		}
		meta = *next
		mutated = true
	}
	for _, def := range vectorDefs {
		if existing, ok := findVectorIndexDefinition(meta.VectorIndexes, def.Name); ok && sameVectorIndexDefinition(existing, def) {
			continue
		}
		next, err := col.CreateVectorIndex(def)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		meta = *next
		mutated = true
	}
	for _, def := range textDefs {
		if existing, ok := findTextIndexDefinition(meta.TextIndexes, def.Name); ok && sameTextIndexDefinition(existing, def) {
			continue
		}
		next, _, err := col.CreateTextIndex(def)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		meta = *next
		mutated = true
	}
	s.invalidateCollectionCache(name)
	mutated = false
	return marshalDocument(bson.D{
		{Key: "ok", Value: 1.0},
		{Key: "createdCollectionAutomatically", Value: createdAutomatically},
		{Key: "numIndexesBefore", Value: numBefore},
		{Key: "numIndexesAfter", Value: int32(1 + len(meta.Indexes) + len(meta.VectorIndexes) + len(meta.TextIndexes))},
	})
}

func (s *Server) listIndexesResponse(command wire.Document) (wire.Document, error) {
	if doc, rejected, err := rejectUnsupportedReadConcern(command); rejected {
		return doc, err
	}
	if doc, err, rejected := s.rejectClusterRoutedLocalMetadataRead("listIndexes"); rejected {
		return doc, err
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	collection, err := commandString(command, "listIndexes")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	name, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	col, err := s.openCollectionCached(name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return commandError(commandCodeNamespaceNotFound, "NamespaceNotFound", "collection not found: "+db+"."+collection)
		}
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	return marshalCursorResponse(db, collection, mongoIndexDocuments(col.MetaView()))
}

func (s *Server) dropIndexesResponse(command wire.Document) (wire.Document, error) {
	if s.clusterSubmitterConfigured() {
		return mongoClusterUnsupportedLocalMutation("dropIndexes")
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	if doc, rejected, err := rejectTransactionalCommand(command, "dropIndexes"); rejected {
		return doc, err
	}
	collection, err := commandString(command, "dropIndexes")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	name, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	s.invalidateCollectionCache(name)
	col, err := s.Collections.OpenCollection(name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return commandError(commandCodeNamespaceNotFound, "NamespaceNotFound", "collection not found: "+db+"."+collection)
		}
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	metaBefore := col.MetaView()
	before := int32(1 + len(metaBefore.Indexes) + len(metaBefore.VectorIndexes) + len(metaBefore.TextIndexes))
	names, all, err := dropIndexNames(command)
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	mutated := false
	defer func() {
		if mutated {
			s.invalidateCollectionCache(name)
		}
	}()
	if all {
		if _, err := col.DropAllIndexes(); err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		mutated = true
		for _, index := range metaBefore.VectorIndexes {
			if _, err := col.DropVectorIndex(index.Name); err != nil {
				return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("dropIndexes partially applied before vector index %q failed: %v", index.Name, err))
			}
			mutated = true
		}
		for _, index := range metaBefore.TextIndexes {
			if _, err := col.DropTextIndex(index.Name); err != nil {
				return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("dropIndexes partially applied before text index %q failed: %v", index.Name, err))
			}
			mutated = true
		}
	} else {
		scalarNames, vectorNames, textNames, err := classifyDropIndexNames(metaBefore, names)
		if err != nil {
			if errors.Is(err, collections.ErrIndexNotFound) {
				return commandError(commandCodeIndexNotFound, "IndexNotFound", "index not found")
			}
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		if len(scalarNames) > 0 {
			if _, err := col.DropIndexes(scalarNames); err != nil {
				if errors.Is(err, collections.ErrIndexNotFound) {
					return commandError(commandCodeIndexNotFound, "IndexNotFound", "index not found")
				}
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			mutated = true
		}
		for _, indexName := range vectorNames {
			if _, err := col.DropVectorIndex(indexName); err != nil {
				if errors.Is(err, collections.ErrIndexNotFound) {
					return commandError(commandCodeIndexNotFound, "IndexNotFound", "index not found")
				}
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			mutated = true
		}
		for _, indexName := range textNames {
			if _, err := col.DropTextIndex(indexName); err != nil {
				if errors.Is(err, collections.ErrIndexNotFound) {
					return commandError(commandCodeIndexNotFound, "IndexNotFound", "index not found")
				}
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			mutated = true
		}
	}
	s.invalidateCollectionCache(name)
	mutated = false
	return marshalDocument(bson.D{
		{Key: "ok", Value: 1.0},
		{Key: "nIndexesWas", Value: before},
	})
}

func (s *Server) getMoreResponse(ctx context.Context, command wire.Document, cursorOwner int64) (wire.Document, error) {
	return s.getMoreResponseWithContext(ctx, command, cursorOwner, false, mongoTxnKey{})
}

func (s *Server) getMoreResponseForTxn(command wire.Document, cursorOwner int64, txnBound bool, txnKey mongoTxnKey) (wire.Document, error) {
	return s.getMoreResponseWithContext(context.Background(), command, cursorOwner, txnBound, txnKey)
}

func (s *Server) getMoreResponseWithContext(ctx context.Context, command wire.Document, cursorOwner int64, txnBound bool, txnKey mongoTxnKey) (wire.Document, error) {
	if doc, rejected, err := rejectUnsupportedReadConcern(command); rejected {
		return doc, err
	}
	cursorID, err := requiredInt64Field(command, "getMore")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	collection, err := commandString(command, "collection")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	batchSize, batchSizeSet, err := optionalInt32FieldWithPresence(command, "batchSize")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	maxTimeMS, maxTimeSet, err := optionalInt64Field(command, "maxTimeMS")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if maxTimeSet && maxTimeMS < 0 {
		return commandError(commandCodeBadValue, "BadValue", "maxTimeMS must be non-negative")
	}
	batchSizeValue, batchSizeSet := normalizeGetMoreBatchSize(batchSize, batchSizeSet)
	ns := db + "." + collection
	if !txnBound {
		if csResp, handled, csErr := s.changeStreamGetMoreResponse(ctx, cursorID, ns, cursorOwner, batchSizeValue, maxTimeMS, maxTimeSet); handled {
			return csResp, csErr
		}
	}
	nextID, nextBatch, ok, err := s.getMoreWithTxn(cursorID, ns, cursorOwner, batchSizeValue, batchSizeSet, maxInt, txnBound, txnKey)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if !ok {
		return commandError(commandCodeCursorNotFound, "CursorNotFound", fmt.Sprintf("cursor not found: %d", cursorID))
	}
	return marshalCursorResponseWithID(ns, nextID, "nextBatch", nextBatch)
}

func (s *Server) killCursorsResponse(command wire.Document, cursorOwner int64) (wire.Document, error) {
	collection, err := commandString(command, "killCursors")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	cursorIDs, err := requiredInt64ArrayField(command, "cursors")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	ns := db + "." + collection
	killed, notFound := s.killCursors(ns, cursorOwner, cursorIDs)
	return marshalDocument(bson.D{
		{Key: "ok", Value: 1.0},
		{Key: "cursorsKilled", Value: int64Array(killed)},
		{Key: "cursorsNotFound", Value: int64Array(notFound)},
		{Key: "cursorsAlive", Value: bson.A{}},
		{Key: "cursorsUnknown", Value: bson.A{}},
	})
}

var (
	simpleUpdateResponse00 = encodeSimpleUpdateResponse(0, 0)
	simpleUpdateResponse10 = encodeSimpleUpdateResponse(1, 0)
	simpleUpdateResponse11 = encodeSimpleUpdateResponse(1, 1)
)

func encodeSimpleUpdateResponse(matched, modified int32) wire.Document {
	buf := make([]byte, 0, 39)
	idx, buf := bsoncore.AppendDocumentStart(buf)
	buf = bsoncore.AppendDoubleElement(buf, "ok", 1.0)
	buf = bsoncore.AppendInt32Element(buf, "n", matched)
	buf = bsoncore.AppendInt32Element(buf, "nModified", modified)
	buf, _ = bsoncore.AppendDocumentEnd(buf, idx)
	return wire.Document(buf)
}

func marshalSimpleUpdateResponse(matched, modified int32) wire.Document {
	if matched == 1 {
		if modified == 1 {
			return simpleUpdateResponse11
		}
		if modified == 0 {
			return simpleUpdateResponse10
		}
	} else if matched == 0 && modified == 0 {
		return simpleUpdateResponse00
	}
	return encodeSimpleUpdateResponse(matched, modified)
}

func marshalUpdateResponse(matched, modified int32, upserted ...[]mongoUpdateUpserted) (wire.Document, error) {
	if len(upserted) == 0 || len(upserted[0]) == 0 {
		return marshalSimpleUpdateResponse(matched, modified), nil
	}
	response := bson.D{
		{Key: "ok", Value: 1.0},
		{Key: "n", Value: matched},
		{Key: "nModified", Value: modified},
	}
	items := make(bson.A, len(upserted[0]))
	for i, item := range upserted[0] {
		items[i] = bson.D{{Key: "index", Value: int32(item.index)}, {Key: "_id", Value: item.id}}
	}
	response = append(response, bson.E{Key: "upserted", Value: items})
	return marshalDocument(response)
}

func marshalUpdateResponseWithWriteErrors(matched, modified int32, upserted []mongoUpdateUpserted, writeErrors []mongoWriteError) (wire.Document, error) {
	if len(upserted) == 0 && len(writeErrors) == 0 {
		return marshalSimpleUpdateResponse(matched, modified), nil
	}
	response := bson.D{{Key: "ok", Value: 1.0}, {Key: "n", Value: matched}, {Key: "nModified", Value: modified}}
	if len(upserted) != 0 {
		items := make(bson.A, len(upserted))
		for i, item := range upserted {
			items[i] = bson.D{{Key: "index", Value: int32(item.index)}, {Key: "_id", Value: item.id}}
		}
		response = append(response, bson.E{Key: "upserted", Value: items})
	}
	return marshalWriteErrorsResponse(response, writeErrors)
}

func marshalDeleteResponse(deleted int32) (wire.Document, error) {
	return marshalDocument(bson.D{
		{Key: "ok", Value: 1.0},
		{Key: "n", Value: deleted},
	})
}

func marshalInsertResponseWithWriteErrors(inserted int32, writeErrors []mongoWriteError) (wire.Document, error) {
	return marshalWriteErrorsResponse(bson.D{{Key: "ok", Value: 1.0}, {Key: "n", Value: inserted}}, writeErrors)
}

func marshalDeleteResponseWithWriteErrors(deleted int32, writeErrors []mongoWriteError) (wire.Document, error) {
	return marshalWriteErrorsResponse(bson.D{{Key: "ok", Value: 1.0}, {Key: "n", Value: deleted}}, writeErrors)
}

func marshalWriteErrorsResponse(response bson.D, writeErrors []mongoWriteError) (wire.Document, error) {
	if len(writeErrors) != 0 {
		items := make(bson.A, len(writeErrors))
		for i, item := range writeErrors {
			code, codeName := commandCodeBadValue, "BadValue"
			if collections.IsDuplicateKeyError(item.err) {
				code, codeName = commandCodeDuplicateKey, "DuplicateKey"
			}
			items[i] = bson.D{{Key: "index", Value: int32(item.index)}, {Key: "code", Value: code}, {Key: "codeName", Value: codeName}, {Key: "errmsg", Value: boundedMongoWriteErrorMessage(item.err)}}
		}
		response = append(response, bson.E{Key: "writeErrors", Value: items})
	}
	return marshalDocument(response)
}

func boundedMongoWriteErrorMessage(err error) string {
	if err == nil {
		return ""
	}
	message := strings.ToValidUTF8(err.Error(), "?")
	runes := []rune(message)
	if len(runes) <= mongoWriteErrorMessageMaxRunes {
		return message
	}
	return string(runes[:mongoWriteErrorMessageMaxRunes]) + "..."
}

func marshalCursorResponse(db, collection string, firstBatch bson.A) (wire.Document, error) {
	return marshalCursorResponseWithID(db+"."+collection, 0, "firstBatch", firstBatch)
}

func marshalCursorResponseWithID(ns string, cursorID int64, batchKey string, batch bson.A) (wire.Document, error) {
	return marshalDocument(bson.D{
		{Key: "cursor", Value: bson.D{
			{Key: "id", Value: cursorID},
			{Key: "ns", Value: ns},
			{Key: batchKey, Value: batch},
		}},
		{Key: "ok", Value: 1.0},
	})
}

func marshalCursorDocumentsResponseWithID(ns string, cursorID int64, batchKey string, batch []wire.Document) (wire.Document, error) {
	batchBytes := findBatchOverheadBytes
	for i, doc := range batch {
		batchBytes += findBatchDocumentBytes(doc, i)
	}
	docIdx, doc := bsoncore.AppendDocumentStart(make([]byte, 0, len(ns)+batchBytes+96))
	cursorIdx, doc := bsoncore.AppendDocumentElementStart(doc, "cursor")
	doc = bsoncore.AppendInt64Element(doc, "id", cursorID)
	doc = bsoncore.AppendStringElement(doc, "ns", ns)
	batchIdx, doc := bsoncore.AppendArrayElementStart(doc, batchKey)
	for i, batchDoc := range batch {
		doc = bsoncore.AppendDocumentElement(doc, bsonArrayIndexKey(i), batchDoc)
	}
	var err error
	doc, err = bsoncore.AppendArrayEnd(doc, batchIdx)
	if err != nil {
		return nil, err
	}
	doc, err = bsoncore.AppendDocumentEnd(doc, cursorIdx)
	if err != nil {
		return nil, err
	}
	doc = bsoncore.AppendDoubleElement(doc, "ok", 1.0)
	doc, err = bsoncore.AppendDocumentEnd(doc, docIdx)
	if err != nil {
		return nil, err
	}
	return wire.Document(doc), nil
}

func marshalCursorDocumentsMsgResponseWithID(requestID, responseTo int32, ns string, cursorID int64, batchKey string, batch []wire.Document) ([]byte, error) {
	return marshalCursorDocumentsMsgResponseWithIDInto(nil, requestID, responseTo, ns, cursorID, batchKey, batch, wire.DefaultMaxMessageLength)
}

func marshalCursorDocumentsMsgResponseWithIDInto(dst []byte, requestID, responseTo int32, ns string, cursorID int64, batchKey string, batch []wire.Document, maxMessageLength int) ([]byte, error) {
	if maxMessageLength <= 0 || maxMessageLength > wire.DefaultMaxMessageLength {
		maxMessageLength = wire.DefaultMaxMessageLength
	}
	batchBytes := findBatchOverheadBytes
	for i, doc := range batch {
		batchBytes += findBatchDocumentBytes(doc, i)
	}
	need := cursorDocumentsMsgResponseLength(ns, batchKey, batchBytes)
	if int64(need) > maxWireMessageLengthInt32Limit {
		return nil, fmt.Errorf("%w: length=%d", wire.ErrMessageTooLarge, need)
	}
	if need > maxMessageLength {
		return nil, fmt.Errorf("%w: length=%d max=%d", wire.ErrMessageTooLarge, need, maxMessageLength)
	}
	dst = ensureWireAppendCapacity(dst, need)
	msg := dst
	base := len(msg)
	msg = appendWireInt32(msg, 0)
	msg = appendWireInt32(msg, requestID)
	msg = appendWireInt32(msg, responseTo)
	msg = appendWireInt32(msg, int32(wire.OpMsg))
	msg = appendWireInt32(msg, 0)
	msg = append(msg, wire.MsgSectionBody)
	docIdx, msg := bsoncore.AppendDocumentStart(msg)
	cursorIdx, msg := bsoncore.AppendDocumentElementStart(msg, "cursor")
	msg = bsoncore.AppendInt64Element(msg, "id", cursorID)
	msg = bsoncore.AppendStringElement(msg, "ns", ns)
	batchIdx, msg := bsoncore.AppendArrayElementStart(msg, batchKey)
	for i, batchDoc := range batch {
		msg = bsoncore.AppendDocumentElement(msg, bsonArrayIndexKey(i), batchDoc)
	}
	var err error
	msg, err = bsoncore.AppendArrayEnd(msg, batchIdx)
	if err != nil {
		return nil, err
	}
	msg, err = bsoncore.AppendDocumentEnd(msg, cursorIdx)
	if err != nil {
		return nil, err
	}
	msg = bsoncore.AppendDoubleElement(msg, "ok", 1.0)
	msg, err = bsoncore.AppendDocumentEnd(msg, docIdx)
	if err != nil {
		return nil, err
	}
	messageLength := len(msg) - base
	if int64(messageLength) > maxWireMessageLengthInt32Limit {
		return nil, fmt.Errorf("%w: length=%d", wire.ErrMessageTooLarge, messageLength)
	}
	if messageLength > maxMessageLength {
		return nil, fmt.Errorf("%w: length=%d max=%d", wire.ErrMessageTooLarge, messageLength, maxMessageLength)
	}
	binary.LittleEndian.PutUint32(msg[base:base+4], uint32(messageLength))
	return msg, nil
}

type indexedRangeCursorResponse struct {
	col           *collections.Collection
	format        collections.DocumentFormat
	server        *Server
	ns            string
	indexName     string
	opts          collections.IndexRangeOptions
	batchKey      string
	maxBatchBytes int
	maxBatchDocs  int
	maxScanDocs   int
	cursorOwner   int64
	singleBatch   bool
}

var errBorrowedRangeMaterialization = errors.New("mongo gateway: borrowed range materialization")

func (r *indexedRangeCursorResponse) documentFormat() collections.DocumentFormat {
	if r.format != "" || r.col == nil {
		return r.format
	}
	return r.col.MetaView().Options.DocumentFormat
}

func (r *indexedRangeCursorResponse) marshalDocument() (wire.Document, error) {
	format := r.documentFormat()
	decoder, err := newFindDocumentDecoder(r.col, format)
	if err != nil {
		return nil, err
	}
	doc, err := marshalIndexedRangeCursorDocumentWithDecoderBounds(r.server, r.cursorOwner, r.singleBatch, r.col, decoder, r.ns, r.indexName, r.opts, r.batchKey, r.maxBatchBytes, r.maxBatchDocs, r.maxScanDocs)
	retry := shouldRetryBorrowedRangeMaterialization(format, err)
	_ = decoder.Close()
	if !retry {
		return doc, err
	}
	decoder, decoderErr := newFindDocumentDecoder(r.col, format)
	if decoderErr != nil {
		return nil, decoderErr
	}
	defer func() { _ = decoder.Close() }()
	return marshalIndexedRangeCursorDocumentWithDecoderBounds(r.server, r.cursorOwner, r.singleBatch, r.col, decoder, r.ns, r.indexName, r.opts, r.batchKey, r.maxBatchBytes, r.maxBatchDocs, r.maxScanDocs)
}

func (r *indexedRangeCursorResponse) marshalMsgIntoWithMaxLength(dst []byte, requestID, responseTo int32, maxMessageLength int) ([]byte, error) {
	format := r.documentFormat()
	decoder, err := newFindDocumentDecoder(r.col, format)
	if err != nil {
		return nil, err
	}
	msg, err := marshalIndexedRangeCursorMsgIntoWithDecoderBounds(dst, requestID, responseTo, r.server, r.cursorOwner, r.singleBatch, r.col, decoder, r.ns, r.indexName, r.opts, r.batchKey, r.maxBatchBytes, r.maxBatchDocs, r.maxScanDocs, maxMessageLength)
	retry := shouldRetryBorrowedRangeMaterialization(format, err)
	_ = decoder.Close()
	if !retry {
		return msg, err
	}
	decoder, decoderErr := newFindDocumentDecoder(r.col, format)
	if decoderErr != nil {
		return nil, decoderErr
	}
	defer func() { _ = decoder.Close() }()
	return marshalIndexedRangeCursorMsgIntoWithDecoderBounds(dst, requestID, responseTo, r.server, r.cursorOwner, r.singleBatch, r.col, decoder, r.ns, r.indexName, r.opts, r.batchKey, r.maxBatchBytes, r.maxBatchDocs, r.maxScanDocs, maxMessageLength)
}

func shouldRetryBorrowedRangeMaterialization(format collections.DocumentFormat, err error) bool {
	return err != nil &&
		errors.Is(err, errBorrowedRangeMaterialization) &&
		format == collections.DocumentFormatTemplateV1
}

func findDocumentDecoderFromMaterializer(col *collections.Collection, materializer *collections.StoredDocumentJSONMaterializer) findDocumentDecoder {
	var format collections.DocumentFormat
	if materializer != nil {
		format = materializer.DocumentFormat()
	}
	return findDocumentDecoder{col: col, format: format, materializer: materializer}
}

func marshalIndexedRangeCursorDocument(server *Server, cursorOwner int64, singleBatch bool, col *collections.Collection, materializer *collections.StoredDocumentJSONMaterializer, ns, indexName string, opts collections.IndexRangeOptions, batchKey string, maxBatchBytes int) (wire.Document, error) {
	return marshalIndexedRangeCursorDocumentWithDecoder(server, cursorOwner, singleBatch, col, findDocumentDecoderFromMaterializer(col, materializer), ns, indexName, opts, batchKey, maxBatchBytes)
}

func marshalIndexedRangeCursorDocumentWithDecoder(server *Server, cursorOwner int64, singleBatch bool, col *collections.Collection, decoder findDocumentDecoder, ns, indexName string, opts collections.IndexRangeOptions, batchKey string, maxBatchBytes int) (wire.Document, error) {
	return marshalIndexedRangeCursorDocumentWithDecoderBounds(server, cursorOwner, singleBatch, col, decoder, ns, indexName, opts, batchKey, maxBatchBytes, 0, 0)
}

func marshalIndexedRangeCursorDocumentWithDecoderBounds(server *Server, cursorOwner int64, singleBatch bool, col *collections.Collection, decoder findDocumentDecoder, ns, indexName string, opts collections.IndexRangeOptions, batchKey string, maxBatchBytes, maxBatchDocs, maxScanDocs int) (wire.Document, error) {
	hintLimit := opts.Limit
	if maxBatchDocs > 0 && (hintLimit <= 0 || maxBatchDocs < hintLimit) {
		hintLimit = maxBatchDocs
	}
	if maxScanDocs > 0 && hintLimit > 64 {
		hintLimit = 64
	}
	builder := newRawCursorDocumentBuilder(make([]byte, 0, rawCursorResponseCapacityHint(ns, hintLimit, maxBatchBytes)), ns, batchKey, maxBatchBytes)
	retainedDocs, err := collectIndexedRangeCursorDocs(col, decoder, indexName, opts, &builder, singleBatch, maxBatchDocs, maxScanDocs)
	if err != nil {
		return nil, err
	}
	doc, err := builder.finish()
	if err != nil {
		return nil, err
	}
	if len(retainedDocs) > 0 {
		cursorID, err := server.openRetainedCursor(ns, retainedDocs, compiledProjection{}, cursorOwner)
		if err != nil {
			return nil, err
		}
		builder.setCursorID(cursorID)
	}
	return wire.Document(doc), nil
}

func marshalIndexedRangeCursorMsgInto(dst []byte, requestID, responseTo int32, server *Server, cursorOwner int64, singleBatch bool, col *collections.Collection, materializer *collections.StoredDocumentJSONMaterializer, ns, indexName string, opts collections.IndexRangeOptions, batchKey string, maxBatchBytes int, maxMessageLength int) ([]byte, error) {
	return marshalIndexedRangeCursorMsgIntoWithDecoderBounds(dst, requestID, responseTo, server, cursorOwner, singleBatch, col, findDocumentDecoderFromMaterializer(col, materializer), ns, indexName, opts, batchKey, maxBatchBytes, 0, 0, maxMessageLength)
}

func marshalIndexedRangeCursorMsgIntoWithDecoder(dst []byte, requestID, responseTo int32, server *Server, cursorOwner int64, singleBatch bool, col *collections.Collection, decoder findDocumentDecoder, ns, indexName string, opts collections.IndexRangeOptions, batchKey string, maxBatchBytes int, maxMessageLength int) ([]byte, error) {
	return marshalIndexedRangeCursorMsgIntoWithDecoderBounds(dst, requestID, responseTo, server, cursorOwner, singleBatch, col, decoder, ns, indexName, opts, batchKey, maxBatchBytes, 0, 0, maxMessageLength)
}

func marshalIndexedRangeCursorMsgIntoWithDecoderBounds(dst []byte, requestID, responseTo int32, server *Server, cursorOwner int64, singleBatch bool, col *collections.Collection, decoder findDocumentDecoder, ns, indexName string, opts collections.IndexRangeOptions, batchKey string, maxBatchBytes, maxBatchDocs, maxScanDocs int, maxMessageLength int) ([]byte, error) {
	if maxMessageLength <= 0 || maxMessageLength > wire.DefaultMaxMessageLength {
		maxMessageLength = int(server.maxMessageLength())
	}
	if maxBatchLimit := maxMessageLength - findBatchResponseReserveBytes; maxBatchLimit < maxBatchBytes {
		if maxBatchLimit < 0 {
			maxBatchLimit = 0
		}
		maxBatchBytes = maxBatchLimit
	}
	hintLimit := opts.Limit
	if maxBatchDocs > 0 && (hintLimit <= 0 || maxBatchDocs < hintLimit) {
		hintLimit = maxBatchDocs
	}
	if maxScanDocs > 0 && hintLimit > 64 {
		hintLimit = 64
	}
	need := wire.HeaderLen + 5 + rawCursorResponseCapacityHint(ns, hintLimit, maxBatchBytes)
	if need > maxMessageLength {
		need = maxMessageLength
	}
	dst = ensureWireAppendCapacity(dst, need)
	msg := dst
	base := len(msg)
	msg = appendWireInt32(msg, 0)
	msg = appendWireInt32(msg, requestID)
	msg = appendWireInt32(msg, responseTo)
	msg = appendWireInt32(msg, int32(wire.OpMsg))
	msg = appendWireInt32(msg, 0)
	msg = append(msg, wire.MsgSectionBody)
	builder := newRawCursorDocumentBuilder(msg, ns, batchKey, maxBatchBytes)
	retainedDocs, err := collectIndexedRangeCursorDocs(col, decoder, indexName, opts, &builder, singleBatch, maxBatchDocs, maxScanDocs)
	if err != nil {
		return msg[:base], err
	}
	msg, err = builder.finish()
	if err != nil {
		return msg[:base], err
	}
	if len(retainedDocs) > 0 {
		cursorID, err := server.openRetainedCursor(ns, retainedDocs, compiledProjection{}, cursorOwner)
		if err != nil {
			return msg[:base], err
		}
		builder.setCursorID(cursorID)
	}
	messageLength := len(msg) - base
	if int64(messageLength) > maxWireMessageLengthInt32Limit {
		return msg[:base], fmt.Errorf("%w: length=%d", wire.ErrMessageTooLarge, messageLength)
	}
	if messageLength > maxMessageLength {
		return msg[:base], fmt.Errorf("%w: length=%d max=%d", wire.ErrMessageTooLarge, messageLength, maxMessageLength)
	}
	binary.LittleEndian.PutUint32(msg[base:base+4], uint32(messageLength))
	return msg, nil
}

func cursorDocumentsMsgResponseLength(ns, batchKey string, batchBytes int) int {
	const (
		messageHeaderAndMsgBodyBytes = wire.HeaderLen + 5
		responseDocumentFixedBytes   = 53
	)
	return messageHeaderAndMsgBodyBytes + responseDocumentFixedBytes + len(ns) + len(batchKey) + batchBytes
}

func collectIndexedRangeCursorDocs(col *collections.Collection, decoder findDocumentDecoder, indexName string, opts collections.IndexRangeOptions, builder *rawCursorDocumentBuilder, singleBatch bool, maxBatchDocs, maxScanDocs int) ([]wire.Document, error) {
	var retainedDocs []wire.Document
	retainOnly := false
	totalDocs := 0
	var scanCapErr error
	_, err := col.ScanBorrowedDocumentsByIndexRange(indexName, opts, func(record collections.BorrowedDocumentRecord) (bool, error) {
		if len(record.Document) == 0 {
			return true, nil
		}
		totalDocs++
		if maxScanDocs > 0 && totalDocs > maxScanDocs {
			scanCapErr = fmt.Errorf("%w: Mongo gateway find candidate set exceeded %d documents", errMongoFindScanCapExceeded, maxScanDocs)
			return false, nil
		}
		doc, err := decoder.decodeBorrowed(record.Document)
		if err != nil {
			return false, fmt.Errorf("%w: %w", errBorrowedRangeMaterialization, err)
		}
		if retainOnly {
			retainedDocs = append(retainedDocs, append(wire.Document(nil), doc...))
			return true, nil
		}
		if maxBatchDocs > 0 && builder.count >= maxBatchDocs {
			if singleBatch {
				return false, nil
			}
			retainOnly = true
			retainedDocs = append(retainedDocs, append(wire.Document(nil), doc...))
			return true, nil
		}
		appended, err := builder.appendDocument(doc)
		if err != nil || appended {
			return appended, err
		}
		if singleBatch {
			return false, nil
		}
		retainOnly = true
		retainedDocs = append(retainedDocs, append(wire.Document(nil), doc...))
		return true, nil
	})
	if scanCapErr != nil {
		return nil, scanCapErr
	}
	if err != nil {
		return nil, err
	}
	return retainedDocs, nil
}

type rawCursorDocumentBuilder struct {
	buf           []byte
	docIdx        int32
	cursorIdx     int32
	cursorIDIdx   int
	batchIdx      int32
	batchBytes    int
	count         int
	maxBatchBytes int
}

func newRawCursorDocumentBuilder(dst []byte, ns, batchKey string, maxBatchBytes int) rawCursorDocumentBuilder {
	docIdx, dst := bsoncore.AppendDocumentStart(dst)
	cursorIdx, dst := bsoncore.AppendDocumentElementStart(dst, "cursor")
	cursorIDIdx := len(dst) + 1 + len("id") + 1
	dst = bsoncore.AppendInt64Element(dst, "id", 0)
	dst = bsoncore.AppendStringElement(dst, "ns", ns)
	batchIdx, dst := bsoncore.AppendArrayElementStart(dst, batchKey)
	return rawCursorDocumentBuilder{
		buf:           dst,
		docIdx:        docIdx,
		cursorIdx:     cursorIdx,
		cursorIDIdx:   cursorIDIdx,
		batchIdx:      batchIdx,
		maxBatchBytes: maxBatchBytes,
	}
}

func (b *rawCursorDocumentBuilder) appendDocument(doc wire.Document) (bool, error) {
	docBytes := findBatchDocumentBytes(doc, b.count)
	if findBatchOverheadBytes+docBytes > b.maxBatchBytes {
		return false, fmt.Errorf("mongo gateway cursor document exceeds max batch bytes: docBytes=%d maxBatchBytes=%d", docBytes, b.maxBatchBytes)
	}
	if b.count > 0 && findBatchOverheadBytes+b.batchBytes+docBytes > b.maxBatchBytes {
		return false, nil
	}
	b.buf = bsoncore.AppendDocumentElement(b.buf, bsonArrayIndexKey(b.count), doc)
	b.batchBytes += docBytes
	b.count++
	return true, nil
}

func (b *rawCursorDocumentBuilder) setCursorID(cursorID int64) {
	if b.cursorIDIdx < 0 || b.cursorIDIdx+8 > len(b.buf) {
		return
	}
	binary.LittleEndian.PutUint64(b.buf[b.cursorIDIdx:b.cursorIDIdx+8], uint64(cursorID))
}

func (b *rawCursorDocumentBuilder) finish() ([]byte, error) {
	var err error
	b.buf, err = bsoncore.AppendArrayEnd(b.buf, b.batchIdx)
	if err != nil {
		return nil, err
	}
	b.buf, err = bsoncore.AppendDocumentEnd(b.buf, b.cursorIdx)
	if err != nil {
		return nil, err
	}
	b.buf = bsoncore.AppendDoubleElement(b.buf, "ok", 1.0)
	b.buf, err = bsoncore.AppendDocumentEnd(b.buf, b.docIdx)
	if err != nil {
		return nil, err
	}
	return b.buf, nil
}

func rawCursorResponseCapacityHint(ns string, limit int, maxBatchBytes int) int {
	const estimatedIndexedRangeDocumentBytes = 1024
	need := len(ns) + 96 + findBatchOverheadBytes
	if limit > 0 {
		need += limit * estimatedIndexedRangeDocumentBytes
	}
	if maxBatchBytes > 0 && need > maxBatchBytes+len(ns)+96 {
		need = maxBatchBytes + len(ns) + 96
	}
	if need > maxRetainedWireWriteBuffer {
		return maxRetainedWireWriteBuffer
	}
	return need
}

func appendWireInt32(dst []byte, v int32) []byte {
	n := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	binary.LittleEndian.PutUint32(dst[n:], uint32(v))
	return dst
}

func ensureWireAppendCapacity(dst []byte, need int) []byte {
	if need <= 0 || cap(dst)-len(dst) >= need {
		return dst
	}
	minCap := len(dst) + need
	newCap := cap(dst) * 2
	if newCap < minCap {
		newCap = minCap
	}
	if minCap <= maxRetainedWireWriteBuffer && newCap > maxRetainedWireWriteBuffer {
		newCap = maxRetainedWireWriteBuffer
	}
	grown := make([]byte, len(dst), newCap)
	copy(grown, dst)
	return grown
}

var bsonArrayIndexKeyCache = func() [128]string {
	var keys [128]string
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}
	return keys
}()

func bsonArrayIndexKey(index int) string {
	if index >= 0 && index < len(bsonArrayIndexKeyCache) {
		return bsonArrayIndexKeyCache[index]
	}
	return strconv.Itoa(index)
}

func (s *Server) openCursor(ns string, docs []wire.Document, projection compiledProjection, batchSize int, explicitBatchSize bool, defaultBatchSize int, owner int64) (int64, bson.A, error) {
	return s.openCursorWithTxn(ns, docs, projection, batchSize, explicitBatchSize, defaultBatchSize, owner, false, mongoTxnKey{})
}

func (s *Server) openCursorForTransaction(ns string, docs []wire.Document, projection compiledProjection, batchSize int, explicitBatchSize bool, defaultBatchSize int, owner int64, txnKey mongoTxnKey) (int64, bson.A, error) {
	return s.openCursorWithTxn(ns, docs, projection, batchSize, explicitBatchSize, defaultBatchSize, owner, true, txnKey)
}

func (s *Server) openCursorWithTxn(ns string, docs []wire.Document, projection compiledProjection, batchSize int, explicitBatchSize bool, defaultBatchSize int, owner int64, txnBound bool, txnKey mongoTxnKey) (int64, bson.A, error) {
	if s.isClosed() {
		return 0, nil, errServerClosed
	}
	batchSize, err := normalizeBatchSize(batchSize, explicitBatchSize, defaultBatchSize)
	if err != nil {
		return 0, nil, err
	}
	// A zero-sized first batch would otherwise defer dotted-path validation to
	// getMore after publishing a cursor. Validate all already-bounded result
	// documents before that externally visible state transition.
	if projectionHasDottedPath(projection) {
		for _, doc := range docs {
			if _, err := projectDocumentWithProjection(doc, projection); err != nil {
				return 0, nil, err
			}
		}
	}
	firstBatch, consumed, err := documentsBatchWithLimit(docs, projection, batchSize, s.maxFindBatchBytes())
	if err != nil {
		return 0, nil, err
	}
	if consumed >= len(docs) {
		return 0, firstBatch, nil
	}
	remaining := docs[consumed:]
	if retainedBytes := documentsBytes(remaining); retainedBytes > s.maxCursorRetainedBytes() {
		return 0, nil, fmt.Errorf("mongo gateway cursor retained bytes exceeds limit: retainedBytes=%d maxBytes=%d", retainedBytes, s.maxCursorRetainedBytes())
	}
	retainedDocs := make([]wire.Document, len(remaining))
	for i, d := range remaining {
		retainedDocs[i] = wire.Document(bytes.Clone(d))
	}
	cursorID, err := s.openRetainedCursorWithTxn(ns, retainedDocs, projection, owner, txnBound, txnKey)
	if err != nil {
		return 0, nil, err
	}
	return cursorID, firstBatch, nil
}

func (s *Server) openRetainedCursor(ns string, docs []wire.Document, projection compiledProjection, owner int64) (int64, error) {
	return s.openRetainedCursorWithTxn(ns, docs, projection, owner, false, mongoTxnKey{})
}

func (s *Server) openRetainedCursorWithTxn(ns string, docs []wire.Document, projection compiledProjection, owner int64, txnBound bool, txnKey mongoTxnKey) (int64, error) {
	if len(docs) == 0 {
		return 0, nil
	}
	retainedBytes := documentsBytes(docs)
	if maxBytes := s.maxCursorRetainedBytes(); retainedBytes > maxBytes {
		return 0, fmt.Errorf("mongo gateway cursor retained bytes exceeds limit: retainedBytes=%d maxBytes=%d", retainedBytes, maxBytes)
	}
	cursorID := s.nextCursorID.Add(1)
	if cursorID == 0 {
		cursorID = s.nextCursorID.Add(1)
	}
	now := time.Now()
	s.cursorMu.Lock()
	defer s.cursorMu.Unlock()
	if s.isClosed() {
		return 0, errServerClosed
	}
	s.reapExpiredCursorsLocked(now)
	if s.cursors == nil {
		s.cursors = make(map[int64]*serverCursor)
	}
	if len(s.cursors) >= s.maxOpenCursors() {
		return 0, errors.New("Mongo gateway cursor limit exceeded")
	}
	principal := AuthUser{}
	if user := s.authUser(owner); user != nil {
		principal = *user
	}
	s.addCursorLocked(cursorID, &serverCursor{
		ns:         ns,
		owner:      owner,
		principal:  principal,
		txnBound:   txnBound,
		txnKey:     txnKey,
		docs:       docs,
		projection: projection,
		pos:        0,
		lastUsed:   now,
	})
	return cursorID, nil
}

func (s *Server) closeTransactionCursors(txnKey mongoTxnKey) {
	if s == nil {
		return
	}
	s.cursorMu.Lock()
	defer s.cursorMu.Unlock()
	for cursorID, cursor := range s.cursors {
		if cursor != nil && cursor.txnBound && cursor.txnKey == txnKey {
			s.deleteCursorLocked(cursorID)
		}
	}
}

// openCompoundIDCursor retains only ordered primary keys from the bounded
// compound index walk. BSON decoding is intentionally deferred to the first
// batch/getMore path so a large cursor is not fully materialized up front.
func (s *Server) openCompoundIDCursor(ns string, col *collections.Collection, ids [][]byte, plan findPlan, batchSize int, explicitBatchSize bool, defaultBatchSize int, owner int64) (int64, bson.A, error) {
	if s.isClosed() {
		return 0, nil, errServerClosed
	}
	batchSize, err := normalizeBatchSize(batchSize, explicitBatchSize, defaultBatchSize)
	if err != nil {
		return 0, nil, err
	}
	if len(ids) == 0 {
		return 0, bson.A{}, nil
	}
	retained := 0
	for _, id := range ids {
		if len(id) > s.maxCursorRetainedBytes()-retained {
			return 0, nil, fmt.Errorf("%w: Mongo gateway compound cursor IDs exceed retained-byte cap", errMongoFindScanCapExceeded)
		}
		retained += len(id)
	}
	planBytes := findPlanCursorRetainedBytes(plan)
	if planBytes > s.maxCursorRetainedBytes()-retained {
		return 0, nil, fmt.Errorf("%w: Mongo gateway compound cursor plan exceeds retained-byte cap", errMongoFindScanCapExceeded)
	}
	retained += planBytes
	retainedPlan := cloneFindPlanForCursor(plan)
	// Compound cursors retain IDs, so their normal batch decoder has not yet
	// observed every result when batchSize is zero (or when a later getMore
	// would reach it). Validate dotted projections before publishing the cursor
	// just as openCursor does for retained BSON documents. This walks one
	// bounded ID at a time and retains no decoded BSON.
	if err := s.preflightCompoundCursorProjection(col, ids, &retainedPlan, plan.projection); err != nil {
		return 0, nil, err
	}
	cursor := &serverCursor{ns: ns, owner: owner, compoundIDs: ids, compoundCollection: col, compoundPlan: &retainedPlan, projection: plan.projection, lastUsed: time.Now()}
	batch, consumed, materialized, err := s.compoundCursorBatch(col, ids, &retainedPlan, plan.projection, 0, batchSize, 0)
	if err != nil {
		return 0, nil, err
	}
	cursor.pos, cursor.materializedBytes = consumed, materialized
	if consumed >= len(ids) {
		return 0, batch, nil
	}
	cursorID := s.nextCursorID.Add(1)
	if cursorID == 0 {
		cursorID = s.nextCursorID.Add(1)
	}
	s.cursorMu.Lock()
	defer s.cursorMu.Unlock()
	if s.isClosed() {
		return 0, nil, errServerClosed
	}
	s.reapExpiredCursorsLocked(time.Now())
	if s.cursors == nil {
		s.cursors = make(map[int64]*serverCursor)
	}
	if len(s.cursors) >= s.maxOpenCursors() {
		return 0, nil, errors.New("Mongo gateway cursor limit exceeded")
	}
	if user := s.authUser(owner); user != nil {
		cursor.principal = *user
	}
	s.addCursorLocked(cursorID, cursor)
	return cursorID, batch, nil
}

func (s *Server) preflightCompoundCursorProjection(col *collections.Collection, ids [][]byte, plan *findPlan, projection compiledProjection) error {
	if !projectionHasDottedPath(projection) {
		return nil
	}
	if col == nil {
		return errors.New("mongo gateway compound cursor has no collection")
	}
	materializer, err := storedDocumentMaterializerForCollection(col)
	if err != nil {
		return err
	}
	defer func() { _ = materializer.Close() }()
	materialized := 0
	for _, id := range ids {
		stored, err := col.Get(id)
		if err != nil {
			return err
		}
		if len(stored) == 0 {
			continue
		}
		doc, err := storedDocumentToBSON(col, materializer, stored)
		if err != nil {
			return err
		}
		if len(doc) > s.maxCursorRetainedBytes()-materialized {
			return fmt.Errorf("%w: Mongo gateway compound cursor projection preflight exceeded %d bytes", errMongoFindScanCapExceeded, s.maxCursorRetainedBytes())
		}
		materialized += len(doc)
		if plan != nil {
			match, err := documentMatchesPlan(doc, *plan)
			if err != nil {
				return err
			}
			if !match {
				continue
			}
		}
		if _, err := projectDocumentWithProjection(doc, projection); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) compoundCursorBatch(col *collections.Collection, ids [][]byte, plan *findPlan, projection compiledProjection, start, maxDocs, committedMaterialized int) (bson.A, int, int, error) {
	if s.compoundCursorBatchHook != nil {
		s.compoundCursorBatchHook()
	}
	if col == nil {
		return nil, 0, 0, errors.New("mongo gateway compound cursor has no collection")
	}
	materializer, err := storedDocumentMaterializerForCollection(col)
	if err != nil {
		return nil, 0, 0, err
	}
	defer func() { _ = materializer.Close() }()
	if maxDocs < 0 || maxDocs > len(ids)-start {
		maxDocs = len(ids) - start
	}
	out := make(bson.A, 0, maxDocs)
	batchBytes, materializedBytes, added, decoded := 0, 0, 0, 0
	for start+decoded < len(ids) && added < maxDocs {
		stored, err := col.Get(ids[start+decoded])
		if err != nil {
			return nil, 0, 0, err
		}
		decoded++
		if len(stored) == 0 {
			continue
		}
		doc, err := storedDocumentToBSON(col, materializer, stored)
		if err != nil {
			return nil, 0, 0, err
		}
		// Decoding is materialization even if a document updated between batches
		// no longer satisfies the retained predicate.  The ID is consumed below,
		// so charge it before the predicate recheck.
		if len(doc) > s.maxCursorRetainedBytes()-committedMaterialized-materializedBytes {
			return nil, 0, 0, fmt.Errorf("%w: Mongo gateway compound cursor materialization exceeded %d bytes", errMongoFindScanCapExceeded, s.maxCursorRetainedBytes())
		}
		materializedBytes += len(doc)
		if plan != nil {
			match, err := documentMatchesPlan(doc, *plan)
			if err != nil {
				return nil, 0, 0, err
			}
			if !match {
				continue
			}
		}
		projected, err := projectDocumentWithProjection(doc, projection)
		if err != nil {
			return nil, 0, 0, err
		}
		docBytes := findBatchDocumentBytes(projected, len(out))
		if findBatchOverheadBytes+docBytes > s.maxFindBatchBytes() {
			return nil, 0, 0, fmt.Errorf("mongo gateway cursor document exceeds max batch bytes: docBytes=%d maxBatchBytes=%d", docBytes, s.maxFindBatchBytes())
		}
		if len(out) > 0 && findBatchOverheadBytes+batchBytes+docBytes > s.maxFindBatchBytes() {
			decoded--
			materializedBytes -= len(doc)
			break
		}
		out = append(out, bson.Raw(projected))
		batchBytes += docBytes
		added++
	}
	return out, decoded, materializedBytes, nil
}

func cursorTxnMatches(cursor *serverCursor, txnBound bool, txnKey mongoTxnKey) bool {
	if cursor == nil {
		return false
	}
	if cursor.txnBound != txnBound {
		return false
	}
	if txnBound && cursor.txnKey != txnKey {
		return false
	}
	return true
}

func cursorOwnerMatches(cursor *serverCursor, owner int64, txnBound bool) bool {
	if cursor == nil {
		return false
	}
	if txnBound && cursor.txnBound {
		return true
	}
	return cursor.owner == owner
}

func (s *Server) getMore(cursorID int64, ns string, owner int64, batchSize int, explicitBatchSize bool, defaultBatchSize int) (int64, bson.A, bool, error) {
	return s.getMoreWithTxn(cursorID, ns, owner, batchSize, explicitBatchSize, defaultBatchSize, false, mongoTxnKey{})
}

func (s *Server) getMoreWithTxn(cursorID int64, ns string, owner int64, batchSize int, explicitBatchSize bool, defaultBatchSize int, txnBound bool, txnKey mongoTxnKey) (int64, bson.A, bool, error) {
	if cursorID == 0 {
		return 0, nil, false, nil
	}
	if explicitBatchSize {
		var err error
		batchSize, err = normalizeBatchSize(batchSize, true, defaultBatchSize)
		if err != nil {
			return 0, nil, false, err
		}
	}
	for {
		s.cursorMu.Lock()
		s.reapExpiredCursorsLocked(time.Now())
		cursor := s.cursors[cursorID]
		principal := s.authUser(owner)
		if cursor == nil || cursor.ns != ns || !cursorOwnerMatches(cursor, owner, txnBound) || !cursorPrincipalMatches(cursor, principal) || !cursorTxnMatches(cursor, txnBound, txnKey) {
			s.cursorMu.Unlock()
			return 0, nil, false, nil
		}
		if cursor.compoundCollection != nil {
			s.cursorMu.Unlock()
			// Do not allow concurrent getMore requests to decode the same IDs while
			// they race optimistically to commit cursor.pos. This per-cursor lock is
			// deliberately acquired after cursorMu so the winner can still publish
			// progress without a lock-order cycle.
			cursor.compoundBatchMu.Lock()
			s.cursorMu.Lock()
			current := s.cursors[cursorID]
			if current == nil || current != cursor || current.ns != ns || !cursorOwnerMatches(current, owner, txnBound) || !cursorPrincipalMatches(current, s.authUser(owner)) || !cursorTxnMatches(current, txnBound, txnKey) {
				s.cursorMu.Unlock()
				cursor.compoundBatchMu.Unlock()
				return 0, nil, false, nil
			}
			startPos := current.pos
			committedMaterialized := current.materializedBytes
			compoundCollection := current.compoundCollection
			compoundIDs := current.compoundIDs
			compoundPlan := current.compoundPlan
			projection := current.projection
			effectiveBatchSize := batchSize
			if !explicitBatchSize {
				effectiveBatchSize = defaultBatchSize
			}
			s.cursorMu.Unlock()
			batch, consumed, materialized, err := s.compoundCursorBatch(compoundCollection, compoundIDs, compoundPlan, projection, startPos, effectiveBatchSize, committedMaterialized)
			if err != nil {
				s.cursorMu.Lock()
				if current := s.cursors[cursorID]; current == cursor && current.pos == startPos {
					s.deleteCursorLocked(cursorID)
				}
				s.cursorMu.Unlock()
				cursor.compoundBatchMu.Unlock()
				return 0, nil, false, err
			}
			s.cursorMu.Lock()
			current = s.cursors[cursorID]
			if current == nil || current != cursor || current.ns != ns || !cursorOwnerMatches(current, owner, txnBound) || !cursorPrincipalMatches(current, s.authUser(owner)) || !cursorTxnMatches(current, txnBound, txnKey) {
				s.cursorMu.Unlock()
				cursor.compoundBatchMu.Unlock()
				return 0, nil, false, nil
			}
			current.pos += consumed
			current.materializedBytes += materialized
			current.lastUsed = time.Now()
			if current.pos >= len(current.compoundIDs) {
				s.deleteCursorLocked(cursorID)
				s.cursorMu.Unlock()
				cursor.compoundBatchMu.Unlock()
				return 0, batch, true, nil
			}
			s.cursorMu.Unlock()
			cursor.compoundBatchMu.Unlock()
			return cursorID, batch, true, nil
		}
		startPos := cursor.pos
		remaining := cursor.docs[startPos:]
		projection := cursor.projection
		effectiveBatchSize := batchSize
		if !explicitBatchSize {
			effectiveBatchSize = defaultBatchSize
		}
		s.cursorMu.Unlock()

		batch, consumed, err := documentsBatchWithLimit(remaining, projection, effectiveBatchSize, s.maxFindBatchBytes())
		if err != nil {
			s.cursorMu.Lock()
			current := s.cursors[cursorID]
			if current == cursor && current.ns == ns && current.owner == owner && current.pos == startPos {
				s.deleteCursorLocked(cursorID)
			}
			s.cursorMu.Unlock()
			return 0, nil, false, err
		}

		s.cursorMu.Lock()
		current := s.cursors[cursorID]
		if current == nil || current != cursor || current.ns != ns || !cursorOwnerMatches(current, owner, txnBound) || !cursorPrincipalMatches(current, s.authUser(owner)) || !cursorTxnMatches(current, txnBound, txnKey) {
			s.cursorMu.Unlock()
			return 0, nil, false, nil
		}
		if current.pos != startPos {
			s.cursorMu.Unlock()
			continue
		}
		current.pos += consumed
		current.lastUsed = time.Now()
		if current.pos >= len(current.docs) {
			s.deleteCursorLocked(cursorID)
			s.cursorMu.Unlock()
			return 0, batch, true, nil
		}
		s.cursorMu.Unlock()
		return cursorID, batch, true, nil
	}
}

func (s *Server) killCursorsForOwner(owner int64) {
	if owner == 0 {
		return
	}
	s.cursorMu.Lock()
	defer s.cursorMu.Unlock()
	for cursorID, cursor := range s.cursors {
		if cursor.owner == owner {
			s.deleteCursorLocked(cursorID)
		}
	}
}

func (s *Server) killCursors(ns string, owner int64, cursorIDs []int64) ([]int64, []int64) {
	s.cursorMu.Lock()
	defer s.cursorMu.Unlock()
	s.reapExpiredCursorsLocked(time.Now())
	killed := make([]int64, 0, len(cursorIDs))
	notFound := make([]int64, 0)
	for _, cursorID := range cursorIDs {
		cursor := s.cursors[cursorID]
		if cursor == nil || cursor.ns != ns || cursor.owner != owner || !cursorPrincipalMatches(cursor, s.authUser(owner)) {
			notFound = append(notFound, cursorID)
			continue
		}
		s.deleteCursorLocked(cursorID)
		killed = append(killed, cursorID)
	}
	return killed, notFound
}

func cursorPrincipalMatches(cursor *serverCursor, principal *AuthUser) bool {
	if cursor == nil {
		return false
	}
	if cursor.principal == (AuthUser{}) {
		return principal == nil
	}
	return principal != nil && cursor.principal == *principal
}

func (s *Server) reapExpiredCursors() {
	timeout := s.cursorIdleTimeout()
	if timeout <= 0 || s.cursorCount.Load() == 0 {
		return
	}
	now := time.Now()
	nowNano := now.UnixNano()
	if lastNano := s.lastCursorReapUnixNano.Load(); lastNano != 0 && nowNano-lastNano < int64(defaultCursorReapInterval) {
		return
	}
	s.cursorMu.Lock()
	defer s.cursorMu.Unlock()
	if !s.lastCursorReap.IsZero() && now.Sub(s.lastCursorReap) < defaultCursorReapInterval {
		s.lastCursorReapUnixNano.Store(s.lastCursorReap.UnixNano())
		return
	}
	s.lastCursorReap = now
	s.lastCursorReapUnixNano.Store(nowNano)
	s.reapExpiredCursorsLocked(now)
}

func (s *Server) reapExpiredCursorsLocked(now time.Time) {
	timeout := s.cursorIdleTimeout()
	if timeout <= 0 {
		return
	}
	cutoff := now.Add(-timeout)
	for cursorID, cursor := range s.cursors {
		if !cursor.lastUsed.IsZero() && !cursor.lastUsed.After(cutoff) {
			s.deleteCursorLocked(cursorID)
		}
	}
}

func (s *Server) addCursorLocked(cursorID int64, cursor *serverCursor) {
	if cursor == nil {
		return
	}
	if s.cursors == nil {
		s.cursors = make(map[int64]*serverCursor)
	}
	if _, ok := s.cursors[cursorID]; !ok {
		s.cursorCount.Add(1)
	}
	s.cursors[cursorID] = cursor
}

func (s *Server) deleteCursorLocked(cursorID int64) bool {
	if s.cursors == nil {
		return false
	}
	cursor, ok := s.cursors[cursorID]
	if !ok {
		return false
	}
	delete(s.cursors, cursorID)
	s.cursorCount.Add(-1)
	if cursor != nil && cursor.changeStream != nil {
		cursor.changeStream.close()
	}
	return true
}

func normalizeBatchSize(batchSize int, explicit bool, defaultBatchSize int) (int, error) {
	if !explicit {
		return defaultBatchSize, nil
	}
	if batchSize < 0 {
		return 0, errors.New("Mongo gateway cursor batchSize must be non-negative")
	}
	return batchSize, nil
}

func normalizeGetMoreBatchSize(batchSize int32, explicit bool) (int, bool) {
	// MongoDB treats getMore batchSize: 0 like an omitted count limit; find
	// batchSize: 0 is intentionally different and opens an empty first batch.
	if explicit && batchSize == 0 {
		return 0, false
	}
	return int(batchSize), explicit
}

func documentsBatch(docs []wire.Document) bson.A {
	out, _, _ := documentsBatchWithLimit(docs, compiledProjection{}, len(docs), maxInt)
	return out
}

func documentsBytes(docs []wire.Document) int {
	total := 0
	for _, doc := range docs {
		if len(doc) > maxInt-total {
			return maxInt
		}
		total += len(doc)
	}
	return total
}

func documentsBatchWithLimit(docs []wire.Document, projection compiledProjection, maxDocs int, maxBytes int) (bson.A, int, error) {
	if maxDocs < 0 || maxDocs > len(docs) {
		maxDocs = len(docs)
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	out := make(bson.A, 0, maxDocs)
	batchBytes := 0
	consumed := 0
	for consumed < maxDocs {
		doc, err := projectDocumentWithProjection(docs[consumed], projection)
		if err != nil {
			return nil, 0, err
		}
		docBytes := findBatchDocumentBytes(doc, len(out))
		if findBatchOverheadBytes+docBytes > maxBytes {
			return nil, 0, fmt.Errorf("mongo gateway cursor document exceeds max batch bytes: docBytes=%d maxBatchBytes=%d", docBytes, maxBytes)
		}
		if len(out) > 0 && findBatchOverheadBytes+batchBytes+docBytes > maxBytes {
			break
		}
		out = append(out, bson.Raw(doc))
		batchBytes += docBytes
		consumed++
	}
	return out, consumed, nil
}

func rawDocumentsBatchLimit(docs []wire.Document, maxDocs int, maxBytes int) (int, error) {
	if maxDocs < 0 || maxDocs > len(docs) {
		maxDocs = len(docs)
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	batchBytes := 0
	consumed := 0
	for consumed < maxDocs {
		docBytes := findBatchDocumentBytes(docs[consumed], consumed)
		if findBatchOverheadBytes+docBytes > maxBytes {
			return 0, fmt.Errorf("mongo gateway cursor document exceeds max batch bytes: docBytes=%d maxBatchBytes=%d", docBytes, maxBytes)
		}
		if consumed > 0 && findBatchOverheadBytes+batchBytes+docBytes > maxBytes {
			break
		}
		batchBytes += docBytes
		consumed++
	}
	return consumed, nil
}

func (s *Server) openOrCreateCollection(name string) (*collections.Collection, error) {
	col, err := s.Collections.OpenCollection(name)
	if err == nil {
		return col, nil
	}
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	col, release, err := s.openOrCreateCollectionForFirstWrite(name)
	if release != nil {
		release()
	}
	return col, err
}

func (s *Server) openOrCreateCollectionForFirstWrite(name string) (*collections.Collection, func(), error) {
	// Register every caller that observed this namespace as missing, then
	// serialize only those callers through their first mutation. CollectionManager
	// still owns any global schema coordination needed by CreateCollection.
	s.collectionCreateMu.Lock()
	registry := s.collectionFirstWrites.Load()
	var pending *collectionFirstWritePending
	if registry != nil {
		pending = registry.byName[name]
	}
	if pending == nil {
		pending = &collectionFirstWritePending{name: name, done: make(chan struct{})}
		byName := make(map[string]*collectionFirstWritePending, 1)
		if registry != nil {
			byName = make(map[string]*collectionFirstWritePending, len(registry.byName)+1)
			for registeredName, registered := range registry.byName {
				byName[registeredName] = registered
			}
		}
		byName[name] = pending
		s.collectionFirstWrites.Store(&collectionFirstWriteRegistry{byName: byName})
	}
	pending.coldRefs++
	s.collectionCreateMu.Unlock()
	pending.mutationMu.Lock()
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			pending.mutationMu.Unlock()
			s.collectionCreateMu.Lock()
			pending.coldRefs--
			if pending.coldRefs == 0 {
				registry := s.collectionFirstWrites.Load()
				if registry != nil && registry.byName[name] == pending {
					if len(registry.byName) == 1 {
						s.collectionFirstWrites.Store(nil)
					} else {
						byName := make(map[string]*collectionFirstWritePending, len(registry.byName)-1)
						for registeredName, registered := range registry.byName {
							if registeredName != name {
								byName[registeredName] = registered
							}
						}
						s.collectionFirstWrites.Store(&collectionFirstWriteRegistry{byName: byName})
					}
				}
				close(pending.done)
			}
			s.collectionCreateMu.Unlock()
		})
	}
	col, err := s.Collections.OpenCollection(name)
	if err == nil {
		// This caller observed the collection as missing before it entered the
		// cold path. Keep it serialized through its mutation too: otherwise a
		// group of waiters can all miss the same document and race their upserts.
		return col, release, nil
	} else if !errors.Is(err, collections.ErrCollectionNotFound) {
		release()
		return nil, nil, err
	}
	if _, createErr := s.Collections.CreateCollection(s.defaultCollectionMeta(name)); createErr != nil {
		release()
		return nil, nil, createErr
	}
	s.invalidateCollectionCache(name)
	col, err = s.Collections.OpenCollection(name)
	if err != nil {
		release()
		return nil, nil, err
	}
	if s.firstWriteAfterCreateHook != nil {
		s.firstWriteAfterCreateHook(name)
	}
	return col, release, nil
}

func (s *Server) openCollectionForMutation(name string) (*collections.Collection, error) {
	if s == nil || s.Collections == nil {
		return nil, collections.ErrCollectionNotFound
	}
	// Native COW Collection handles are immutable and resolve live schema via
	// the native semantic engine on every operation, so sharing the cached
	// handle across concurrent mutations is race-free. Legacy non-native
	// Collection handles mutate c.meta during writes and must open per-call.
	useCache := s.Collections.UsesNativeCommandWALApply()
	var (
		col *collections.Collection
		err error
	)
	if useCache {
		col, err = s.openCollectionCached(name)
	} else {
		col, err = s.Collections.OpenCollection(name)
	}
	if err != nil {
		return col, err
	}
	registry := s.collectionFirstWrites.Load()
	if registry == nil {
		return col, nil
	}
	waited := false
	for {
		pending := registry.byName[name]
		if pending == nil {
			if waited {
				if useCache {
					s.invalidateCollectionCache(name)
					return s.openCollectionCached(name)
				}
				return s.Collections.OpenCollection(name)
			}
			return col, nil
		}
		if s.firstWriteBeforeWaitHook != nil {
			s.firstWriteBeforeWaitHook(pending)
		}
		<-pending.done
		waited = true
		registry = s.collectionFirstWrites.Load()
		if registry == nil {
			if useCache {
				s.invalidateCollectionCache(name)
				return s.openCollectionCached(name)
			}
			return s.Collections.OpenCollection(name)
		}
	}
}

func (s *Server) defaultCollectionMeta(name string) *collections.CollectionMeta {
	return &collections.CollectionMeta{
		Name:    name,
		Options: s.DefaultCollectionOptions,
	}
}

func (s *Server) applyDefaultIndexOptions(def collections.IndexDefinition) collections.IndexDefinition {
	if def.StoragePolicy == collections.RootStorageDefault {
		def.StoragePolicy = s.DefaultIndexStoragePolicy
	}
	return def
}

func commandString(doc wire.Document, key string) (string, error) {
	value := bson.Raw(doc).Lookup(key)
	if value.IsZero() {
		return "", fmt.Errorf("Mongo command missing %q", key)
	}
	out, ok := value.StringValueOK()
	if !ok {
		return "", fmt.Errorf("Mongo command field %q must be a string", key)
	}
	if out == "" {
		return "", fmt.Errorf("Mongo command field %q cannot be empty", key)
	}
	return out, nil
}

func commandOptionalDocument(doc wire.Document, key string) (wire.Document, error) {
	value := bson.Raw(doc).Lookup(key)
	if value.IsZero() {
		return nil, nil
	}
	out, ok := value.DocumentOK()
	if !ok {
		return nil, fmt.Errorf("Mongo command field %q must be a document", key)
	}
	return wire.Document(out), nil
}

func requiredDocumentField(doc wire.Document, key string) (wire.Document, error) {
	value := bson.Raw(doc).Lookup(key)
	if value.IsZero() {
		return nil, fmt.Errorf("Mongo command missing %q", key)
	}
	out, ok := value.DocumentOK()
	if !ok {
		return nil, fmt.Errorf("Mongo command field %q must be a document", key)
	}
	return wire.Document(out), nil
}

func optionalBoolField(doc wire.Document, key string) (bool, error) {
	value := bson.Raw(doc).Lookup(key)
	if value.IsZero() {
		return false, nil
	}
	out, ok := value.BooleanOK()
	if !ok {
		return false, fmt.Errorf("Mongo command field %q must be a boolean", key)
	}
	return out, nil
}

func optionalInt32Field(doc wire.Document, key string) (int32, error) {
	out, _, err := optionalInt32FieldWithPresence(doc, key)
	return out, err
}

func optionalInt32FieldWithPresence(doc wire.Document, key string) (int32, bool, error) {
	value := bson.Raw(doc).Lookup(key)
	if value.IsZero() {
		return 0, false, nil
	}
	if out, ok := value.Int32OK(); ok {
		return out, true, nil
	}
	if out, ok := value.Int64OK(); ok {
		if out < 0 || out > int64(^uint32(0)>>1) {
			return 0, true, fmt.Errorf("Mongo command field %q is out of int32 range", key)
		}
		return int32(out), true, nil
	}
	return 0, true, fmt.Errorf("Mongo command field %q must be an integer", key)
}

func requiredInt64Field(doc wire.Document, key string) (int64, error) {
	value := bson.Raw(doc).Lookup(key)
	if value.IsZero() {
		return 0, fmt.Errorf("Mongo command missing %q", key)
	}
	if out, ok := strictBSONInt64(value); ok {
		return out, nil
	}
	return 0, fmt.Errorf("Mongo command field %q must be an integer", key)
}

func requiredInt64ArrayField(doc wire.Document, key string) ([]int64, error) {
	value := bson.Raw(doc).Lookup(key)
	if value.IsZero() {
		return nil, fmt.Errorf("Mongo command missing %q", key)
	}
	array, ok := value.ArrayOK()
	if !ok {
		return nil, fmt.Errorf("Mongo command field %q must be an array", key)
	}
	values, err := array.Values()
	if err != nil {
		return nil, err
	}
	out := make([]int64, 0, len(values))
	for i, value := range values {
		item, ok := strictBSONInt64(value)
		if !ok {
			return nil, fmt.Errorf("Mongo command field %q[%d] must be an integer", key, i)
		}
		out = append(out, item)
	}
	return out, nil
}

func strictBSONInt64(value bson.RawValue) (int64, bool) {
	if out, ok := value.Int64OK(); ok {
		return out, true
	}
	if out, ok := value.Int32OK(); ok {
		return int64(out), true
	}
	return 0, false
}

func int64Array(values []int64) bson.A {
	out := make(bson.A, 0, len(values))
	for _, value := range values {
		out = append(out, value)
	}
	return out
}

func collectionNameFilter(filter wire.Document) (string, error) {
	if filter == nil {
		return "", nil
	}
	elements, err := bson.Raw(filter).Elements()
	if err != nil {
		return "", err
	}
	if len(elements) == 0 {
		return "", nil
	}
	if len(elements) != 1 {
		return "", errors.New("Mongo gateway listCollections filter currently supports name equality only")
	}
	key, err := elements[0].KeyErr()
	if err != nil {
		return "", err
	}
	if key != "name" {
		return "", errors.New("Mongo gateway listCollections filter currently supports name equality only")
	}
	name, ok := elements[0].Value().StringValueOK()
	if !ok {
		return "", errors.New("Mongo gateway listCollections name filter must be a string")
	}
	return name, nil
}

func databaseNameFilter(filter wire.Document) (string, error) {
	if filter == nil {
		return "", nil
	}
	elements, err := bson.Raw(filter).Elements()
	if err != nil {
		return "", err
	}
	if len(elements) == 0 {
		return "", nil
	}
	if len(elements) != 1 {
		return "", errors.New("Mongo gateway listDatabases filter currently supports name equality only")
	}
	key, err := elements[0].KeyErr()
	if err != nil {
		return "", err
	}
	if key != "name" {
		return "", errors.New("Mongo gateway listDatabases filter currently supports name equality only")
	}
	name, ok := elements[0].Value().StringValueOK()
	if !ok {
		return "", errors.New("Mongo gateway listDatabases name filter must be a string")
	}
	if err := validateMongoDatabaseName(name); err != nil {
		return "", err
	}
	return name, nil
}

func commandDocumentArray(doc wire.Document, key string) ([]wire.Document, error) {
	value := bson.Raw(doc).Lookup(key)
	if value.IsZero() {
		return nil, fmt.Errorf("Mongo command missing %q", key)
	}
	array, ok := value.ArrayOK()
	if !ok {
		return nil, fmt.Errorf("Mongo command field %q must be an array", key)
	}
	if len(array) < 5 || array[len(array)-1] != 0 {
		return nil, fmt.Errorf("Mongo command field %q is malformed", key)
	}
	rem := array[4 : len(array)-1]
	// Calibrate initial slice capacity from the first embedded document size so
	// multi-MiB batches of ~1 KiB docs do not over-allocate 16,384 slots.
	unitEst := 128
	if len(rem) >= 7 && rem[0] == byte(bson.TypeEmbeddedDocument) {
		k := 1
		for k < len(rem) && rem[k] != 0 {
			k++
		}
		if k+5 <= len(rem) {
			firstLen := int(int32(binary.LittleEndian.Uint32(rem[k+1 : k+5])))
			if firstLen >= 64 {
				unitEst = firstLen + k + 1
			}
		}
	}
	capHint := len(rem)/unitEst + 16
	if capHint < 4 {
		capHint = 4
	} else if capHint > 16384 {
		capHint = 16384
	}
	out := make([]wire.Document, 0, capHint)
	for i := 0; len(rem) > 0; i++ {
		// Fast path for well-formed array of embedded documents (type 0x03).
		if rem[0] == byte(bson.TypeEmbeddedDocument) {
			k := 1
			for k < len(rem) && rem[k] != 0 {
				k++
			}
			if k+5 <= len(rem) {
				vStart := k + 1
				docLen := int(int32(binary.LittleEndian.Uint32(rem[vStart : vStart+4])))
				if docLen >= 5 && vStart+docLen <= len(rem) && rem[vStart+docLen-1] == 0 {
					out = append(out, wire.Document(rem[vStart:vStart+docLen]))
					rem = rem[vStart+docLen:]
					continue
				}
			}
		}
		elem, next, ok := bsoncore.ReadElement(rem)
		if !ok {
			// Fall back to standard array.Values() for exact error reporting.
			if _, err := array.Values(); err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("Mongo command field %q[%d] is malformed", key, i)
		}
		val := elem.Value()
		if bson.Type(val.Type) != bson.TypeEmbeddedDocument {
			return nil, fmt.Errorf("Mongo command field %q[%d] must be a document", key, i)
		}
		docBytes, ok := val.DocumentOK()
		if !ok {
			return nil, fmt.Errorf("Mongo command field %q[%d] must be a document", key, i)
		}
		out = append(out, wire.Document(docBytes))
		rem = next
	}
	return out, nil
}

func commandDocuments(doc wire.Document, sequences []wire.DocumentSequence, key string) ([]wire.Document, error) {
	var sequenceDocs []wire.Document
	for _, seq := range sequences {
		if seq.Identifier != key {
			continue
		}
		if sequenceDocs != nil {
			return nil, fmt.Errorf("Mongo command contains multiple %q document sequences", key)
		}
		sequenceDocs = seq.Documents
	}
	arrayValue := bson.Raw(doc).Lookup(key)
	if sequenceDocs != nil {
		if !arrayValue.IsZero() {
			return nil, fmt.Errorf("Mongo command contains both %q array and document sequence", key)
		}
		return sequenceDocs, nil
	}
	return commandDocumentArray(doc, key)
}

func idEqualityFilterValue(filter wire.Document, commandName string) (bson.RawValue, error) {
	if contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: filter}); ok && len(contents) != 0 {
		elem, next, elemOK := bsoncore.ReadElement(contents)
		if elemOK && len(next) == 0 && len(elem) >= 5 &&
			elem[1] == '_' && elem[2] == 'i' && elem[3] == 'd' && elem[4] == 0 {
			id := bson.RawValue{Type: bson.Type(elem[0]), Value: elem[5:]}
			if id.Type == bson.TypeRegex {
				return bson.RawValue{}, fmt.Errorf("Mongo gateway %s currently requires an _id equality filter", commandName)
			}
			return id, nil
		}
	}
	elements, err := bson.Raw(filter).Elements()
	if err != nil {
		return bson.RawValue{}, err
	}
	if len(elements) != 1 {
		return bson.RawValue{}, fmt.Errorf("Mongo gateway %s currently supports exactly one _id equality predicate", commandName)
	}
	key, err := elements[0].KeyErr()
	if err != nil {
		return bson.RawValue{}, err
	}
	if key != "_id" {
		return bson.RawValue{}, fmt.Errorf("Mongo gateway %s currently requires an _id equality filter", commandName)
	}
	id := elements[0].Value()
	if id.Type == bson.TypeRegex {
		return bson.RawValue{}, fmt.Errorf("Mongo gateway %s currently requires an _id equality filter", commandName)
	}
	return id, nil
}

const maxCachedGatewayNamespaces = 4096

func rawBSONStringBytes(v bsoncore.Value) ([]byte, bool) {
	if v.Type != bsoncore.TypeString || len(v.Data) < 5 {
		return nil, false
	}
	n := binary.LittleEndian.Uint32(v.Data[:4])
	if n == 0 || uint64(len(v.Data)) != 4+uint64(n) || v.Data[3+n] != 0 {
		return nil, false
	}
	return v.Data[4 : 3+n], true
}

func (s *Server) resolveGatewayCollectionNameBytes(dbBytes, collectionBytes []byte) (string, error) {
	if len(collectionBytes) == 0 {
		return "", errors.New("Mongo collection name cannot be empty")
	}
	if len(dbBytes) == 0 {
		return "", errors.New("Mongo database name cannot be empty")
	}
	if s != nil && len(dbBytes)+1+len(collectionBytes) <= 128 &&
		bytes.IndexByte(dbBytes, 0) < 0 && bytes.IndexByte(collectionBytes, 0) < 0 {
		var keyBuf [128]byte
		n := copy(keyBuf[:], dbBytes)
		keyBuf[n] = 0
		n += 1 + copy(keyBuf[n+1:], collectionBytes)
		if snap := s.namespaceNamesSnap.Load(); snap != nil {
			if cached, ok := (*snap)[string(keyBuf[:n])]; ok {
				return cached, nil
			}
		}
		name, err := gatewayCollectionName(string(dbBytes), string(collectionBytes))
		if err != nil {
			return "", err
		}
		s.namespaceMu.Lock()
		if s.namespaceNames == nil {
			s.namespaceNames = make(map[string]string, 16)
		}
		if existing, ok := s.namespaceNames[string(keyBuf[:n])]; ok {
			s.namespaceMu.Unlock()
			return existing, nil
		}
		if len(s.namespaceNames) < maxCachedGatewayNamespaces {
			s.namespaceNames[string(keyBuf[:n])] = name
			snap := make(map[string]string, len(s.namespaceNames))
			for k, v := range s.namespaceNames {
				snap[k] = v
			}
			s.namespaceNamesSnap.Store(&snap)
		}
		s.namespaceMu.Unlock()
		return name, nil
	}
	return gatewayCollectionName(string(dbBytes), string(collectionBytes))
}

func gatewayCollectionName(db, collection string) (string, error) {
	if collection == "" {
		return "", errors.New("Mongo collection name cannot be empty")
	}
	if err := validateMongoDatabaseName(db); err != nil {
		return "", err
	}
	name := db + "." + collection
	if err := collections.ValidateCollectionName(name); err != nil {
		return "", err
	}
	return name, nil
}

func validateMongoDatabaseName(db string) error {
	if db == "" {
		return errors.New("Mongo database name cannot be empty")
	}
	if strings.ContainsAny(db, "\x00/:") {
		return errors.New("Mongo database name contains reserved punctuation")
	}
	return nil
}

// prepareInsertDocument converts one wire BSON document into the collection's
// configured storage format. Callers pass documents parsed from validated wire
// messages or produced by gateway update materialization.
func prepareInsertDocument(doc wire.Document, format collections.DocumentFormat) ([]byte, []byte, error) {
	raw := bson.Raw(doc)
	id := raw.Lookup("_id")
	if id.IsZero() {
		var decoded bson.D
		if err := bson.Unmarshal(raw, &decoded); err != nil {
			return nil, nil, err
		}
		decoded = append(bson.D{{Key: "_id", Value: bson.NewObjectID()}}, decoded...)
		encoded, err := bson.Marshal(decoded)
		if err != nil {
			return nil, nil, err
		}
		raw = bson.Raw(encoded)
		id = raw.Lookup("_id")
	}
	key, err := encodePrimaryKey(id)
	if err != nil {
		return nil, nil, err
	}
	if format == collections.DocumentFormatBSON {
		return key, raw, nil
	}
	if err := validateSupportedDocument(raw); err != nil {
		return nil, nil, err
	}
	stored, err := bson.MarshalExtJSON(raw, true, false)
	if err != nil {
		return nil, nil, err
	}
	if format == collections.DocumentFormatTemplateV1 {
		stored, err = collections.EncodeTemplateV1DocumentJSON(stored)
		if err != nil {
			return nil, nil, err
		}
	}
	return key, stored, nil
}

func storedDocumentMaterializerForCollection(col *collections.Collection) (*collections.StoredDocumentJSONMaterializer, error) {
	if col == nil {
		return nil, nil
	}
	switch col.MetaView().Options.DocumentFormat {
	case collections.DocumentFormatDefault, collections.DocumentFormatJSON:
		return nil, nil
	default:
		return col.NewStoredDocumentJSONMaterializer()
	}
}

func borrowedStoredDocumentToBSON(materializer *collections.StoredDocumentJSONMaterializer, stored []byte) (wire.Document, error) {
	// Borrowed scan callbacks already run under the collection's captured read
	// state. Do not call back into Collection here; doing so can block behind a
	// writer while the callback still holds the borrowed scan lock.
	return storedDocumentToBSON(nil, materializer, stored)
}

func storedDocumentToBSON(col *collections.Collection, materializer *collections.StoredDocumentJSONMaterializer, stored []byte) (wire.Document, error) {
	if materializer != nil {
		if materializer.DocumentFormat() == collections.DocumentFormatBSON {
			// Stored BSON bytes are validated when the gateway accepts or builds
			// the document. Keep a cheap frame check but avoid repeating full BSON
			// validation on every hot read response.
			if err := validateStoredBSONFrame(stored); err != nil {
				return nil, err
			}
			return wire.Document(stored), nil
		}
		materialized, err := materializer.StoredDocumentJSON(stored)
		if err != nil {
			// A reused template-v1 resolver can lag a concurrently fetched document.
			// Retry once with a fresh snapshot before surfacing the original error.
			if col != nil {
				if fresh, freshErr := col.StoredDocumentJSON(stored); freshErr == nil {
					materialized = fresh
					err = nil
				}
			}
			if err != nil {
				return nil, err
			}
		}
		stored = materialized
	}
	var raw bson.Raw
	if err := bson.UnmarshalExtJSON(stored, true, &raw); err != nil {
		return nil, err
	}
	return wire.Document(raw), nil
}

// findDocumentDecoder decodes stored collection documents using a previously
// captured DocumentFormat so BSON collections skip allocating a
// StoredDocumentJSONMaterializer (and its redundant MetaView/snapshot cut).
type findDocumentDecoder struct {
	col          *collections.Collection
	format       collections.DocumentFormat
	materializer *collections.StoredDocumentJSONMaterializer
}

func newFindDocumentDecoder(col *collections.Collection, format collections.DocumentFormat) (findDocumentDecoder, error) {
	if col == nil {
		return findDocumentDecoder{format: format}, nil
	}
	switch format {
	case collections.DocumentFormatDefault, collections.DocumentFormatJSON, collections.DocumentFormatBSON:
		return findDocumentDecoder{col: col, format: format}, nil
	default:
		materializer, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return findDocumentDecoder{}, err
		}
		return findDocumentDecoder{col: col, format: format, materializer: materializer}, nil
	}
}

func (d *findDocumentDecoder) Close() error {
	if d == nil || d.materializer == nil {
		return nil
	}
	err := d.materializer.Close()
	d.materializer = nil
	return err
}

func (d findDocumentDecoder) decode(stored []byte) (wire.Document, error) {
	return storedDocumentToBSONWithFormat(d.col, d.format, d.materializer, stored)
}

func (d findDocumentDecoder) decodeBorrowed(stored []byte) (wire.Document, error) {
	// Borrowed scan callbacks already run under the collection's captured read
	// state. Do not call back into Collection here.
	return storedDocumentToBSONWithFormat(nil, d.format, d.materializer, stored)
}

func storedDocumentToBSONWithFormat(col *collections.Collection, format collections.DocumentFormat, materializer *collections.StoredDocumentJSONMaterializer, stored []byte) (wire.Document, error) {
	if format == collections.DocumentFormatBSON {
		if err := validateStoredBSONFrame(stored); err != nil {
			return nil, err
		}
		return wire.Document(stored), nil
	}
	return storedDocumentToBSON(col, materializer, stored)
}

func validateStoredBSONFrame(doc []byte) error {
	if len(doc) < 5 {
		return fmt.Errorf("stored BSON document too short: %d", len(doc))
	}
	size := int(int32(binary.LittleEndian.Uint32(doc[:4])))
	if size < 0 {
		return fmt.Errorf("stored BSON document has negative length header: %d", size)
	}
	if size < 5 {
		return fmt.Errorf("stored BSON document length=%d below minimum", size)
	}
	if size != len(doc) {
		return fmt.Errorf("stored BSON document length=%d available=%d", size, len(doc))
	}
	if doc[len(doc)-1] != 0 {
		return errors.New("stored BSON document missing terminator")
	}
	return nil
}

func applySetUpdate(doc wire.Document, update wire.Document) (wire.Document, bool, error) {
	updateElements, err := bson.Raw(update).Elements()
	if err != nil {
		return nil, false, err
	}
	if len(updateElements) != 1 {
		return nil, false, errors.New("Mongo gateway update currently supports exactly one $set operator")
	}
	operator, err := updateElements[0].KeyErr()
	if err != nil {
		return nil, false, err
	}
	if operator != "$set" {
		return nil, false, errors.New("Mongo gateway update currently supports $set only")
	}
	setDoc, ok := updateElements[0].Value().DocumentOK()
	if !ok {
		return nil, false, errors.New("Mongo gateway $set value must be a document")
	}
	sets, setOrder, err := parseSetDocument(setDoc)
	if err == nil {
		return applySetFields(doc, sets, setOrder)
	}
	mutation, mutationErr := parseMongoMutation(update)
	if mutationErr != nil {
		return nil, false, mutationErr
	}
	return applyMongoMutation(doc, mutation)
}

func applyBSONSetUpdate(doc wire.Document, fields []collections.BSONSetField) (wire.Document, bool, error) {
	sets := make(map[string]bson.RawValue, len(fields))
	setOrder := make([]string, 0, len(fields))
	for _, field := range fields {
		sets[field.Key] = field.Value
		setOrder = append(setOrder, field.Key)
	}
	return applySetFields(doc, sets, setOrder)
}

func applySetFields(doc wire.Document, sets map[string]bson.RawValue, setOrder []string) (wire.Document, bool, error) {
	if len(sets) == 0 {
		return doc, false, nil
	}

	elements, err := bson.Raw(doc).Elements()
	if err != nil {
		return nil, false, err
	}
	out := make(bson.D, 0, len(elements)+len(sets))
	used := make(map[string]struct{}, len(sets))
	changed := false
	for _, elem := range elements {
		key, err := elem.KeyErr()
		if err != nil {
			return nil, false, err
		}
		value := elem.Value()
		if replacement, ok := sets[key]; ok {
			if !replacement.Equal(value) {
				changed = true
			}
			value = replacement
			used[key] = struct{}{}
		}
		out = append(out, bson.E{Key: key, Value: value})
	}
	for _, key := range setOrder {
		if _, ok := used[key]; ok {
			continue
		}
		out = append(out, bson.E{Key: key, Value: sets[key]})
		changed = true
	}
	raw, err := bson.Marshal(out)
	if err != nil {
		return nil, false, err
	}
	return finalizeMongoMutationResult(wire.Document(raw), changed, nil)
}

type mongoMutationField struct {
	name  string
	value bson.RawValue
}

type mongoMutationArrayField struct {
	name   string
	values []bson.RawValue
}

type mongoMutation struct {
	set, setOnInsert, inc []mongoMutationField
	min, max, mul         []mongoMutationField
	currentDate           []mongoMutationCurrentDateField
	rename                []mongoMutationRenameField
	pop                   []mongoMutationPopField
	unset                 []string
	push, addToSet        []mongoMutationArrayField
	pull, pullAll         []mongoMutationArrayField
	positional            []positionalUpdateOp
	replace               wire.Document
}

const mongoMutationMaxEachValues = 256
const mongoMutationMaxTargets = 256

// Bound $addToSet duplicate checks so one update cannot monopolize a mutation
// callback by comparing every candidate with an arbitrarily large stored array.
const mongoMutationMaxAddToSetComparisons = 65536

// Decimal128 comparison currently normalizes finite values through big.Rat.
// Keep the expensive subset small even when the raw BSON byte budget admits
// many compact Decimal128 operands with very large exponents.
const mongoMutationMaxAddToSetDecimalComparisons = 1024

// Also bound the raw BSON value bytes examined by duplicate comparisons. This
// applies before mutation, including when this modifier is combined with others.
const mongoMutationMaxAddToSetComparisonBytes uint64 = 8 << 20

// MongoDB limits update paths to 100 components; enforce it before recursive mutation.
const mongoMutationMaxPathDepth = 100

// MongoDB limits BSON nesting to 100 levels. Validate raw containers before a
// modifier reaches BSON decoding, which recursively materializes the document.
const mongoMutationMaxBSONNesting = 100

// Slow nested mutation decoding is bounded independently from BSON nesting.
const mongoMutationMaxDecodedElements = 65536

// MongoDB BSON objects are capped at 16 MiB. Pair that byte ceiling with the
// element cap above before slow-path decoding can build an unbounded Go graph.
const mongoMutationMaxDecodedBSONBytes = 16 << 20

// parseMongoMutation validates the shared modifier subset before any document is changed.
func parseMongoMutation(update wire.Document) (mongoMutation, error) {
	updateValue := bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: update}
	first, _, err := mongoMutationFirstRawElement(updateValue)
	if err != nil {
		return mongoMutation{}, errors.New("Mongo gateway update must be a non-empty document")
	}
	if first == nil {
		return mongoMutation{replace: update}, nil
	}
	if !mongoMutationElementHasDollarKey(first) {
		if err := mongoMutationForEachRawElement(update, func(element bsoncore.Element) error {
			if mongoMutationElementHasDollarKey(element) {
				return errors.New("Mongo gateway update cannot mix replacement fields and operators")
			}
			return nil
		}); err != nil {
			return mongoMutation{}, err
		}
		if _, err := validateMongoReplacement(update); err != nil {
			return mongoMutation{}, err
		}
		return mongoMutation{replace: update}, nil
	}
	mutation := mongoMutation{}
	seen := make(map[string]struct{})
	err = mongoMutationForEachRawElement(updateValue.Value, func(elem bsoncore.Element) error {
		op := string(elem.KeyBytes())
		switch op {
		case "$set", "$setOnInsert", "$inc", "$unset", "$push", "$addToSet", "$min", "$max", "$mul", "$currentDate", "$rename", "$pop", "$pull", "$pullAll":
		default:
			return fmt.Errorf("Mongo gateway unsupported update operator %q", op)
		}
		opValue, err := elem.ValueErr()
		if err != nil {
			return err
		}
		if bson.Type(opValue.Type) != bson.TypeEmbeddedDocument {
			return fmt.Errorf("Mongo gateway %s value must be a document", op)
		}
		return mongoMutationForEachRawElement(opValue.Data, func(item bsoncore.Element) error {
			name := string(item.KeyBytes())
			arrayPath, posKind, subPath, err := parsePositionalPath(name)
			if err != nil {
				return err
			}
			if _, ok := seen[name]; ok {
				return fmt.Errorf("Mongo gateway update operators cannot target field %q more than once", name)
			}
			if len(seen) == mongoMutationMaxTargets {
				return fmt.Errorf("Mongo gateway update exceeds %d target fields", mongoMutationMaxTargets)
			}
			seen[name] = struct{}{}
			itemValue, err := item.ValueErr()
			if err != nil {
				return err
			}
			value := bson.RawValue{Type: bson.Type(itemValue.Type), Value: itemValue.Data}
			if err := validateMongoMutationOperandNesting(op, name, value); err != nil {
				return err
			}
			if err := value.Validate(); err != nil {
				return err
			}
			if posKind != positionalNone {
				var popKind positionalOpKind
				switch op {
				case "$set":
					popKind = positionalOpSet
				case "$inc":
					if !mongoMutationNumeric(value) {
						return fmt.Errorf("Mongo gateway $inc field %q must be numeric", name)
					}
					popKind = positionalOpInc
				case "$unset":
					popKind = positionalOpUnset
				default:
					return fmt.Errorf("Mongo gateway update operator %q does not support positional path %q", op, name)
				}
				arrayKey := strings.Join(arrayPath, ".")
				for _, existing := range mutation.positional {
					if existing.arrayKey == arrayKey && existing.kind != posKind {
						return fmt.Errorf("Mongo gateway update cannot mix '$' and '$[]' positional operators on array %q", arrayKey)
					}
				}
				mutation.positional = append(mutation.positional, positionalUpdateOp{
					op:        popKind,
					rawPath:   name,
					arrayPath: arrayPath,
					arrayKey:  arrayKey,
					kind:      posKind,
					subPath:   subPath,
					value:     cloneBSONRawValue(value),
				})
				return nil
			}
			switch op {
			case "$set":
				mutation.set = append(mutation.set, mongoMutationField{name, value})
			case "$setOnInsert":
				mutation.setOnInsert = append(mutation.setOnInsert, mongoMutationField{name, value})
			case "$inc":
				if !mongoMutationNumeric(value) {
					return fmt.Errorf("Mongo gateway $inc field %q must be numeric", name)
				}
				mutation.inc = append(mutation.inc, mongoMutationField{name, value})
			case "$unset":
				mutation.unset = append(mutation.unset, name)
			case "$push", "$addToSet":
				values, err := mongoMutationArrayValues(op, name, value)
				if err != nil {
					return err
				}
				field := mongoMutationArrayField{name: name, values: values}
				if op == "$push" {
					mutation.push = append(mutation.push, field)
				} else {
					mutation.addToSet = append(mutation.addToSet, field)
				}
			case "$min":
				if !isMongoMinMaxSupportedScalar(value.Type) {
					return fmt.Errorf("Mongo gateway $min does not support operand type %s on field %q", value.Type, name)
				}
				mutation.min = append(mutation.min, mongoMutationField{name, value})
			case "$max":
				if !isMongoMinMaxSupportedScalar(value.Type) {
					return fmt.Errorf("Mongo gateway $max does not support operand type %s on field %q", value.Type, name)
				}
				mutation.max = append(mutation.max, mongoMutationField{name, value})
			case "$mul":
				if !mongoMutationNumeric(value) {
					return fmt.Errorf("Mongo gateway $mul field %q must be numeric", name)
				}
				mutation.mul = append(mutation.mul, mongoMutationField{name, value})
			case "$currentDate":
				spec, err := parseMongoCurrentDateSpec(name, value)
				if err != nil {
					return err
				}
				mutation.currentDate = append(mutation.currentDate, spec)
			case "$rename":
				dst, ok := value.StringValueOK()
				if !ok {
					return fmt.Errorf("Mongo gateway $rename target for %q must be a string", name)
				}
				if err := validateMongoMutationPath(dst); err != nil {
					return err
				}
				if dst == name {
					return fmt.Errorf("Mongo gateway $rename source and target %q must differ", name)
				}
				if _, dup := seen[dst]; dup {
					return fmt.Errorf("Mongo gateway update operators cannot target field %q more than once", dst)
				}
				seen[dst] = struct{}{}
				mutation.rename = append(mutation.rename, mongoMutationRenameField{from: name, to: dst})
			case "$pop":
				spec, err := parseMongoPopSpec(name, value)
				if err != nil {
					return err
				}
				mutation.pop = append(mutation.pop, spec)
			case "$pull":
				val, err := parseMongoPullSpec(name, value)
				if err != nil {
					return err
				}
				mutation.pull = append(mutation.pull, mongoMutationArrayField{name: name, values: []bson.RawValue{val}})
			case "$pullAll":
				vals, err := parseMongoPullAllSpec(name, value)
				if err != nil {
					return err
				}
				mutation.pullAll = append(mutation.pullAll, mongoMutationArrayField{name: name, values: vals})
			}
			return nil
		})
	})
	if err != nil {
		return mongoMutation{}, err
	}
	if err := validateMongoMutationPathConflicts(seen); err != nil {
		return mongoMutation{}, err
	}
	return mutation, nil
}

func applyMongoMutation(doc wire.Document, mutation mongoMutation) (wire.Document, bool, error) {
	return applyMongoMutationWithOptions(doc, mutation, false)
}

func applyMongoMutationWithOptions(doc wire.Document, mutation mongoMutation, upsertInsert bool) (wire.Document, bool, error) {
	if len(mutation.replace) != 0 {
		updated, changed, err := applyMongoReplacement(doc, mutation.replace)
		return finalizeMongoMutationResult(updated, changed, err)
	}
	if !upsertInsert && mongoMutationUsesTopLevelFields(mutation) {
		updated, changed, err := applyMongoMutationTopLevel(doc, mutation)
		return finalizeMongoMutationResult(updated, changed, err)
	}
	if err := validateMongoMutationDecodeInputs(doc, mutation, upsertInsert); err != nil {
		return nil, false, err
	}
	var out bson.D
	if err := bson.Unmarshal(doc, &out); err != nil {
		return nil, false, err
	}
	if err := validateMongoMutationAddToSetBudget(bson.Raw(doc), mutation.addToSet); err != nil {
		return nil, false, err
	}
	if err := validateMongoMutationPullBudget(bson.Raw(doc), mutation.pull, mutation.pullAll); err != nil {
		return nil, false, err
	}
	changed := false
	applyFields := func(fields []mongoMutationField, operation string) error {
		for _, field := range fields {
			var fieldChanged bool
			var err error
			switch operation {
			case "$set":
				value, decodeErr := mongoMutationDecodeValue(field.value)
				if decodeErr != nil {
					err = decodeErr
				} else {
					out, fieldChanged, err = mongoMutationSetPath(out, strings.Split(field.name, "."), value)
				}
			case "$inc":
				out, fieldChanged, err = mongoMutationIncrementPath(out, strings.Split(field.name, "."), field.value)
			}
			if err != nil {
				return err
			}
			changed = changed || fieldChanged
		}
		return nil
	}
	if err := applyFields(mutation.set, "$set"); err != nil {
		return nil, false, err
	}
	if upsertInsert {
		if err := applyFields(mutation.setOnInsert, "$set"); err != nil {
			return nil, false, err
		}
	}
	if err := applyFields(mutation.inc, "$inc"); err != nil {
		return nil, false, err
	}
	for _, name := range mutation.unset {
		var fieldChanged bool
		var err error
		out, fieldChanged, err = mongoMutationUnsetPath(out, strings.Split(name, "."))
		if err != nil {
			return nil, false, err
		}
		changed = changed || fieldChanged
	}
	for _, field := range mutation.push {
		var fieldChanged bool
		var err error
		out, fieldChanged, err = mongoMutationArrayPath(out, strings.Split(field.name, "."), field.values, false)
		if err != nil {
			return nil, false, err
		}
		changed = changed || fieldChanged
	}
	for _, field := range mutation.addToSet {
		var fieldChanged bool
		var err error
		out, fieldChanged, err = mongoMutationArrayPath(out, strings.Split(field.name, "."), field.values, true)
		if err != nil {
			return nil, false, err
		}
		changed = changed || fieldChanged
	}
	for _, field := range mutation.min {
		var fieldChanged bool
		var err error
		out, fieldChanged, err = mongoMutationMinMaxPath(out, strings.Split(field.name, "."), field.value, false)
		if err != nil {
			return nil, false, err
		}
		changed = changed || fieldChanged
	}
	for _, field := range mutation.max {
		var fieldChanged bool
		var err error
		out, fieldChanged, err = mongoMutationMinMaxPath(out, strings.Split(field.name, "."), field.value, true)
		if err != nil {
			return nil, false, err
		}
		changed = changed || fieldChanged
	}
	for _, field := range mutation.mul {
		var fieldChanged bool
		var err error
		out, fieldChanged, err = mongoMutationMulPath(out, strings.Split(field.name, "."), field.value)
		if err != nil {
			return nil, false, err
		}
		changed = changed || fieldChanged
	}
	if len(mutation.currentDate) > 0 {
		now := time.Now().UTC()
		for _, field := range mutation.currentDate {
			var fieldChanged bool
			var err error
			out, fieldChanged, err = mongoMutationCurrentDatePath(out, field, now)
			if err != nil {
				return nil, false, err
			}
			changed = changed || fieldChanged
		}
	}
	for _, field := range mutation.rename {
		var fieldChanged bool
		var err error
		out, fieldChanged, err = mongoMutationRenamePath(out, field.from, field.to)
		if err != nil {
			return nil, false, err
		}
		changed = changed || fieldChanged
	}
	for _, field := range mutation.pop {
		var fieldChanged bool
		var err error
		out, fieldChanged, err = mongoMutationPopPath(out, field)
		if err != nil {
			return nil, false, err
		}
		changed = changed || fieldChanged
	}
	for _, field := range mutation.pull {
		var fieldChanged bool
		var err error
		out, fieldChanged, err = mongoMutationPullPath(out, field.name, field.values)
		if err != nil {
			return nil, false, err
		}
		changed = changed || fieldChanged
	}
	for _, field := range mutation.pullAll {
		var fieldChanged bool
		var err error
		out, fieldChanged, err = mongoMutationPullPath(out, field.name, field.values)
		if err != nil {
			return nil, false, err
		}
		changed = changed || fieldChanged
	}
	if !changed {
		return doc, false, nil
	}
	raw, err := bson.Marshal(out)
	return finalizeMongoMutationResult(wire.Document(raw), true, err)
}

// finalizeMongoMutationResult rejects a result that would exceed MongoDB's
// container-nesting limit before the caller can commit it.
func finalizeMongoMutationResult(doc wire.Document, changed bool, err error) (wire.Document, bool, error) {
	if err != nil || !changed {
		return doc, changed, err
	}
	if err := validateMongoMutationRawNesting(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: doc}); err != nil {
		return nil, false, err
	}
	return doc, true, nil
}

func mongoMutationUsesTopLevelFields(mutation mongoMutation) bool {
	if len(mutation.setOnInsert) != 0 || len(mutation.push) != 0 || len(mutation.addToSet) != 0 ||
		len(mutation.min) != 0 || len(mutation.max) != 0 || len(mutation.mul) != 0 ||
		len(mutation.currentDate) != 0 || len(mutation.rename) != 0 ||
		len(mutation.pop) != 0 || len(mutation.pull) != 0 || len(mutation.pullAll) != 0 {
		return false
	}
	for _, field := range mutation.set {
		if strings.Contains(field.name, ".") {
			return false
		}
	}
	for _, field := range mutation.inc {
		if strings.Contains(field.name, ".") {
			return false
		}
	}
	for _, name := range mutation.unset {
		if strings.Contains(name, ".") {
			return false
		}
	}
	return true
}

func applyMongoMutationTopLevel(doc wire.Document, mutation mongoMutation) (wire.Document, bool, error) {
	set := make(map[string]bson.RawValue, len(mutation.set))
	inc := make(map[string]bson.RawValue, len(mutation.inc))
	unset := make(map[string]struct{}, len(mutation.unset))
	for _, field := range mutation.set {
		set[field.name] = field.value
	}
	for _, field := range mutation.inc {
		inc[field.name] = field.value
	}
	for _, name := range mutation.unset {
		unset[name] = struct{}{}
	}
	elements, err := bson.Raw(doc).Elements()
	if err != nil {
		return nil, false, err
	}
	out := make(bson.D, 0, len(elements)+len(set)+len(inc))
	seen := make(map[string]struct{}, len(elements))
	changed := false
	for _, elem := range elements {
		name, _ := elem.KeyErr()
		value := elem.Value()
		seen[name] = struct{}{}
		if _, ok := unset[name]; ok {
			changed = true
			continue
		}
		if next, ok := set[name]; ok {
			if !next.Equal(value) {
				changed = true
			}
			value = next
		}
		if delta, ok := inc[name]; ok {
			next, err := mongoMutationIncrement(value, delta)
			if err != nil {
				return nil, false, err
			}
			if !next.Equal(value) {
				changed = true
			}
			value = next
		}
		out = append(out, bson.E{Key: name, Value: value})
	}
	for _, field := range mutation.set {
		if _, ok := seen[field.name]; !ok {
			out = append(out, bson.E{Key: field.name, Value: field.value})
			changed = true
		}
	}
	for _, field := range mutation.inc {
		if _, ok := seen[field.name]; !ok {
			out = append(out, bson.E{Key: field.name, Value: field.value})
			changed = true
		}
	}
	if !changed {
		return doc, false, nil
	}
	raw, err := bson.Marshal(out)
	return wire.Document(raw), true, err
}

func mongoMutationArrayValues(op, name string, value bson.RawValue) ([]bson.RawValue, error) {
	if value.Type != bson.TypeEmbeddedDocument {
		return []bson.RawValue{value}, nil
	}
	first, remaining, err := mongoMutationFirstRawElement(value)
	if err != nil {
		return nil, err
	}
	if first == nil {
		return []bson.RawValue{value}, nil
	}
	if !mongoMutationElementHasDollarKey(first) {
		return []bson.RawValue{value}, nil
	}
	if string(first.KeyBytes()) != "$each" || len(remaining) != 0 {
		return nil, fmt.Errorf("Mongo gateway %s field %q only supports a scalar or $each", op, name)
	}
	array, err := first.ValueErr()
	if err != nil {
		return nil, err
	}
	if bson.Type(array.Type) != bson.TypeArray {
		return nil, fmt.Errorf("Mongo gateway %s field %q $each must be an array", op, name)
	}
	values := make([]bson.RawValue, 0, mongoMutationMaxEachValues)
	err = mongoMutationForEachRawElement(array.Data, func(element bsoncore.Element) error {
		if len(values) == mongoMutationMaxEachValues {
			return fmt.Errorf("Mongo gateway %s field %q $each exceeds %d values", op, name, mongoMutationMaxEachValues)
		}
		item, err := element.ValueErr()
		if err != nil {
			return err
		}
		values = append(values, bson.RawValue{Type: bson.Type(item.Type), Value: item.Data})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return values, nil
}

func validateMongoMutationPath(path string) error {
	if path == "" || strings.HasPrefix(path, ".") || strings.HasSuffix(path, ".") || strings.Contains(path, "..") {
		return errors.New("Mongo gateway update path must contain non-empty segments")
	}
	segments := strings.Split(path, ".")
	if len(segments) > mongoMutationMaxPathDepth {
		return fmt.Errorf("Mongo gateway update path exceeds %d components", mongoMutationMaxPathDepth)
	}
	for index, segment := range segments {
		if index == 0 && segment == "_id" {
			return errors.New("Mongo gateway update cannot modify _id")
		}
		if index > 0 && mongoMutationDecimalPathSegment(segment) {
			return errors.New("Mongo gateway update does not support numeric array-index paths")
		}
		if strings.HasPrefix(segment, "$") {
			return errors.New("Mongo gateway update does not support positional paths or array filters")
		}
	}
	return nil
}

func validateMongoMutationRawNesting(value bson.RawValue) error {
	type frame struct {
		remaining []byte
		depth     int
	}
	container, ok := mongoMutationDecodeContainer(value)
	if !ok {
		return nil
	}
	remaining, ok := rawBSONContainerContents(container)
	if !ok {
		return errors.New("Mongo gateway invalid BSON container")
	}
	// BSON documents include their root container in the nesting limit.
	stack := []frame{{remaining: remaining, depth: 1}}
	for len(stack) != 0 {
		last := len(stack) - 1
		current := &stack[last]
		if len(current.remaining) == 0 {
			stack = stack[:last]
			continue
		}
		element, next, ok := bsoncore.ReadElement(current.remaining)
		if !ok {
			return errors.New("Mongo gateway invalid BSON container")
		}
		if err := element.Validate(); err != nil {
			return err
		}
		current.remaining = next
		childValue, err := element.ValueErr()
		if err != nil {
			return err
		}
		child, isContainer := mongoMutationDecodeContainer(bson.RawValue{Type: bson.Type(childValue.Type), Value: childValue.Data})
		if isContainer {
			if current.depth == mongoMutationMaxBSONNesting {
				return fmt.Errorf("Mongo gateway BSON nesting exceeds %d levels", mongoMutationMaxBSONNesting)
			}
			childRemaining, ok := rawBSONContainerContents(child)
			if !ok {
				return errors.New("Mongo gateway invalid BSON container")
			}
			stack = append(stack, frame{remaining: childRemaining, depth: current.depth + 1})
		}
	}
	return nil
}

// mongoMutationDecodeContainer returns a raw BSON document/array that a slow
// mutation decode will recursively materialize. CodeWithScope carries a scope
// document and must therefore follow the same bounds as explicit containers.
func mongoMutationDecodeContainer(value bson.RawValue) (bson.RawValue, bool) {
	if value.Type == bson.TypeEmbeddedDocument || value.Type == bson.TypeArray {
		return value, true
	}
	if value.Type != bson.TypeCodeWithScope {
		return bson.RawValue{}, false
	}
	_, scope, remaining, ok := bsoncore.ReadCodeWithScope(value.Value)
	if !ok || len(remaining) != 0 {
		return bson.RawValue{}, false
	}
	return bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: scope}, true
}

func validateMongoMutationOperandsNesting(update wire.Document) error {
	return mongoMutationForEachRawElement(update, func(element bsoncore.Element) error {
		if !mongoMutationElementHasDollarKey(element) {
			return nil
		}
		value, err := element.ValueErr()
		if err != nil || bson.Type(value.Type) != bson.TypeEmbeddedDocument {
			return err
		}
		operator := string(element.KeyBytes())
		return mongoMutationForEachRawElement(value.Data, func(item bsoncore.Element) error {
			operand, err := item.ValueErr()
			if err != nil {
				return err
			}
			return validateMongoMutationOperandNesting(operator, string(item.KeyBytes()), bson.RawValue{Type: bson.Type(operand.Type), Value: operand.Data})
		})
	})
}

// validateMongoMutationOperandNesting keeps $each admission bounded before
// walking nested values. Other operands use the shared raw nesting walk.
func validateMongoMutationOperandNesting(operator, name string, value bson.RawValue) error {
	if operator != "$push" && operator != "$addToSet" || value.Type != bson.TypeEmbeddedDocument {
		return validateMongoMutationRawNesting(value)
	}
	first, remaining, err := mongoMutationFirstRawElement(value)
	if err != nil || first == nil || !mongoMutationElementHasDollarKey(first) {
		return validateMongoMutationRawNesting(value)
	}
	if string(first.KeyBytes()) != "$each" || len(remaining) != 0 {
		// parseMongoMutation reports unsupported modifier syntax without walking it.
		return nil
	}
	array, err := first.ValueErr()
	if err != nil || bson.Type(array.Type) != bson.TypeArray {
		return err
	}
	count := 0
	return mongoMutationForEachRawElement(array.Data, func(element bsoncore.Element) error {
		if count == mongoMutationMaxEachValues {
			return fmt.Errorf("Mongo gateway %s field %q $each exceeds %d values", operator, name, mongoMutationMaxEachValues)
		}
		count++
		item, err := element.ValueErr()
		if err != nil {
			return err
		}
		return validateMongoMutationRawNesting(bson.RawValue{Type: bson.Type(item.Type), Value: item.Data})
	})
}

func validateMongoMutationTargetCount(update wire.Document) error {
	first, _, err := mongoMutationFirstRawElement(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: update})
	if err != nil || first == nil || !mongoMutationElementHasDollarKey(first) {
		return err
	}
	count := 0
	return mongoMutationForEachRawElement(update, func(element bsoncore.Element) error {
		value, err := element.ValueErr()
		if err != nil || bson.Type(value.Type) != bson.TypeEmbeddedDocument {
			return err
		}
		return mongoMutationForEachRawElement(value.Data, func(bsoncore.Element) error {
			count++
			if count > mongoMutationMaxTargets {
				return fmt.Errorf("Mongo gateway update exceeds %d target fields", mongoMutationMaxTargets)
			}
			return nil
		})
	})
}

func mongoMutationForEachRawElement(raw []byte, visit func(bsoncore.Element) error) error {
	contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: raw})
	if !ok {
		return errors.New("Mongo gateway invalid BSON document")
	}
	for len(contents) != 0 {
		element, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return errors.New("Mongo gateway invalid BSON document")
		}
		if err := element.Validate(); err != nil {
			return err
		}
		if err := visit(element); err != nil {
			return err
		}
		contents = next
	}
	return nil
}

func mongoMutationFirstRawElement(value bson.RawValue) (bsoncore.Element, []byte, error) {
	contents, ok := rawBSONContainerContents(value)
	if !ok {
		return nil, nil, errors.New("Mongo gateway invalid BSON container")
	}
	if len(contents) == 0 {
		return nil, nil, nil
	}
	element, remaining, ok := bsoncore.ReadElement(contents)
	if !ok {
		return nil, nil, errors.New("Mongo gateway invalid BSON container")
	}
	if err := element.Validate(); err != nil {
		return nil, nil, err
	}
	return element, remaining, nil
}

func mongoMutationElementHasDollarKey(element bsoncore.Element) bool {
	key := element.KeyBytes()
	return len(key) != 0 && key[0] == '$'
}

func mongoMutationDecimalPathSegment(segment string) bool {
	for _, r := range segment {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func validateMongoMutationAddToSetBudget(doc bson.Raw, fields []mongoMutationArrayField) error {
	remaining := mongoMutationMaxAddToSetComparisons
	remainingBytes := mongoMutationMaxAddToSetComparisonBytes
	remainingDecimalComparisons := mongoMutationMaxAddToSetDecimalComparisons
	for _, field := range fields {
		existingValues, err := mongoMutationRawArrayPathValues(doc, strings.Split(field.name, "."))
		if err != nil {
			return err
		}
		existing := len(existingValues)
		values := len(field.values)
		candidateComparisons := values * (values - 1) / 2
		if candidateComparisons > remaining || (existing != 0 && values > (remaining-candidateComparisons)/existing) {
			return fmt.Errorf("Mongo gateway $addToSet exceeds %d duplicate comparisons", mongoMutationMaxAddToSetComparisons)
		}
		comparisonBytes, ok := mongoMutationAddToSetComparisonBytes(existingValues, field.values, remainingBytes)
		if !ok {
			return fmt.Errorf("Mongo gateway $addToSet exceeds %d comparison bytes", mongoMutationMaxAddToSetComparisonBytes)
		}
		decimalComparisons, ok := mongoMutationAddToSetDecimalComparisonWork(existingValues, field.values, remainingDecimalComparisons)
		if !ok {
			return fmt.Errorf("Mongo gateway $addToSet exceeds %d Decimal128 comparisons", mongoMutationMaxAddToSetDecimalComparisons)
		}
		remaining -= candidateComparisons + existing*values
		remainingBytes -= comparisonBytes
		remainingDecimalComparisons -= decimalComparisons
	}
	return nil
}

// mongoMutationAddToSetDecimalComparisonWork mirrors the equality traversal so
// byte-identical nested numeric leaves do not consume the Decimal128 budget.
// It also mirrors membership short-circuiting and compares later candidates
// only with values that would actually be admitted. Validation remains separate
// because equality treats malformed containers as unequal while mutation
// admission must fail closed.
func mongoMutationAddToSetDecimalComparisonWork(existing, candidates []bson.RawValue, limit int) (int, bool) {
	for _, values := range [][]bson.RawValue{existing, candidates} {
		for _, value := range values {
			if mongoMutationRawValueDecimal128NormalizationLeaves(value) == maxInt {
				return 0, false
			}
		}
	}
	remaining := limit
	compare := func(left, right bson.RawValue) (bool, bool) {
		if left.Type == right.Type && bytes.Equal(left.Value, right.Value) {
			return true, true
		}
		equal, err := rawValuesEqualModeBudget(left, right, true, &remaining)
		return equal, err == nil
	}
	if len(candidates) > mongoMutationMaxEachValues {
		return limit - remaining, false
	}
	var admitted [mongoMutationMaxEachValues]int
	admittedCount := 0
	for candidateIndex, candidate := range candidates {
		duplicate := false
		for _, stored := range existing {
			equal, ok := compare(candidate, stored)
			if !ok {
				return limit - remaining, false
			}
			if equal {
				duplicate = true
				break
			}
		}
		if duplicate {
			continue
		}
		for _, earlierIndex := range admitted[:admittedCount] {
			equal, ok := compare(candidate, candidates[earlierIndex])
			if !ok {
				return limit - remaining, false
			}
			if equal {
				duplicate = true
				break
			}
		}
		if !duplicate {
			admitted[admittedCount] = candidateIndex
			admittedCount++
		}
	}
	return limit - remaining, true
}

func mongoMutationRawValueDecimal128NormalizationLeaves(value bson.RawValue) int {
	values := []bson.RawValue{value}
	count := 0
	for len(values) != 0 {
		last := len(values) - 1
		current := values[last]
		values = values[:last]
		switch current.Type {
		case bson.TypeDecimal128:
			count += decimal128NormalizationCount(current)
		case bson.TypeEmbeddedDocument, bson.TypeArray:
			contents, ok := rawBSONContainerContents(current)
			if !ok {
				return maxInt
			}
			for len(contents) != 0 {
				element, remaining, ok := bsoncore.ReadElement(contents)
				if !ok || element.Validate() != nil {
					return maxInt
				}
				raw, err := element.ValueErr()
				if err != nil {
					return maxInt
				}
				values = append(values, bson.RawValue{Type: bson.Type(raw.Type), Value: raw.Data})
				contents = remaining
			}
		case bson.TypeCodeWithScope:
			_, scope, remaining, ok := bsoncore.ReadCodeWithScope(current.Value)
			if !ok || len(remaining) != 0 {
				return maxInt
			}
			values = append(values, bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: scope})
		}
	}
	return count
}

func mongoMutationRawArrayPathValues(doc bson.Raw, path []string) ([]bson.RawValue, error) {
	for index, segment := range path {
		value := doc.Lookup(segment)
		if value.IsZero() {
			return nil, nil
		}
		if index == len(path)-1 {
			if value.Type != bson.TypeArray {
				return nil, nil
			}
			return value.Array().Values()
		}
		if value.Type != bson.TypeEmbeddedDocument {
			return nil, nil
		}
		doc = value.Document()
	}
	return nil, nil
}

func mongoMutationAddToSetComparisonBytes(existing, candidates []bson.RawValue, limit uint64) (uint64, bool) {
	if len(candidates) == 0 {
		return 0, true
	}
	var existingBytes, candidateBytes uint64
	for _, value := range existing {
		existingBytes += uint64(len(value.Value) + 1)
	}
	for _, value := range candidates {
		candidateBytes += uint64(len(value.Value) + 1)
	}
	candidateCount := uint64(len(candidates))
	if existingBytes > limit/candidateCount {
		return 0, false
	}
	used := candidateCount * existingBytes
	multiplier := uint64(len(existing) + len(candidates) - 1)
	if multiplier == 0 {
		return used, true
	}
	if candidateBytes > (limit-used)/multiplier {
		return 0, false
	}
	return used + multiplier*candidateBytes, true
}

func validateMongoMutationPathConflicts(paths map[string]struct{}) error {
	for path := range paths {
		segments := strings.Split(path, ".")
		for i := len(segments) - 1; i > 0; i-- {
			ancestor := strings.Join(segments[:i], ".")
			if _, ok := paths[ancestor]; ok {
				return fmt.Errorf("Mongo gateway update paths %q and %q conflict", ancestor, path)
			}
		}
	}
	return nil
}

func mongoMutationDecodeValue(value bson.RawValue) (any, error) {
	var decoded any
	if err := value.Unmarshal(&decoded); err != nil {
		return nil, err
	}
	return decoded, nil
}

type mongoMutationDecodeBudget struct {
	bytes    uint64
	elements int
}

// validateMongoMutationDecodeInputs admits every raw value that slow mutation
// decoding can unmarshal against one shared budget before it decodes any of
// them. This prevents a many-field mutation from multiplying per-value limits.
func validateMongoMutationDecodeInputs(doc wire.Document, mutation mongoMutation, upsertInsert bool) error {
	budget := mongoMutationDecodeBudget{}
	if err := budget.validate(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: doc}); err != nil {
		return err
	}
	validateFields := func(fields []mongoMutationField) error {
		for _, field := range fields {
			if err := budget.validate(field.value); err != nil {
				return err
			}
		}
		return nil
	}
	if err := validateFields(mutation.set); err != nil {
		return err
	}
	if upsertInsert {
		if err := validateFields(mutation.setOnInsert); err != nil {
			return err
		}
	}
	if err := validateFields(mutation.inc); err != nil {
		return err
	}
	if err := validateFields(mutation.min); err != nil {
		return err
	}
	if err := validateFields(mutation.max); err != nil {
		return err
	}
	validateArrays := func(fields []mongoMutationArrayField) error {
		for _, field := range fields {
			for _, value := range field.values {
				if err := budget.validate(value); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := validateArrays(mutation.push); err != nil {
		return err
	}
	if err := validateArrays(mutation.addToSet); err != nil {
		return err
	}
	if err := validateArrays(mutation.pull); err != nil {
		return err
	}
	return validateArrays(mutation.pullAll)
}

// validate streams raw BSON before a slow mutation calls bson.Unmarshal. The
// caller shares this budget across the stored document and every decoded
// mutation operand, bounding both retained bytes and decoded Go values.
func (budget *mongoMutationDecodeBudget) validate(value bson.RawValue) error {
	valueBytes := uint64(len(value.Value))
	if valueBytes > mongoMutationMaxDecodedBSONBytes-budget.bytes {
		return fmt.Errorf("Mongo gateway mutation BSON exceeds %d decoded bytes", mongoMutationMaxDecodedBSONBytes)
	}
	budget.bytes += valueBytes
	container, ok := mongoMutationDecodeContainer(value)
	if !ok {
		return value.Validate()
	}
	type frame struct {
		remaining []byte
		depth     int
	}
	contents, ok := rawBSONContainerContents(container)
	if !ok {
		return errors.New("Mongo gateway invalid BSON container")
	}
	stack := []frame{{remaining: contents, depth: 1}}
	for len(stack) != 0 {
		last := len(stack) - 1
		current := &stack[last]
		if len(current.remaining) == 0 {
			stack = stack[:last]
			continue
		}
		element, next, ok := bsoncore.ReadElement(current.remaining)
		if !ok {
			return errors.New("Mongo gateway invalid BSON container")
		}
		if err := element.Validate(); err != nil {
			return err
		}
		current.remaining = next
		budget.elements++
		if budget.elements > mongoMutationMaxDecodedElements {
			return fmt.Errorf("Mongo gateway mutation BSON exceeds %d decoded elements", mongoMutationMaxDecodedElements)
		}
		childValue, err := element.ValueErr()
		if err != nil {
			return err
		}
		child, isContainer := mongoMutationDecodeContainer(bson.RawValue{Type: bson.Type(childValue.Type), Value: childValue.Data})
		if !isContainer {
			continue
		}
		if current.depth == mongoMutationMaxBSONNesting {
			return fmt.Errorf("Mongo gateway BSON nesting exceeds %d levels", mongoMutationMaxBSONNesting)
		}
		childContents, ok := rawBSONContainerContents(child)
		if !ok {
			return errors.New("Mongo gateway invalid BSON container")
		}
		stack = append(stack, frame{remaining: childContents, depth: current.depth + 1})
	}
	return nil
}

func mongoMutationPathIndex(doc bson.D, key string) int {
	for i := range doc {
		if doc[i].Key == key {
			return i
		}
	}
	return -1
}

func mongoMutationNestedDocument(value any, path string) (bson.D, error) {
	doc, ok := value.(bson.D)
	if !ok {
		return nil, fmt.Errorf("Mongo gateway cannot traverse non-document field %q", path)
	}
	return doc, nil
}

func mongoMutationSetPath(doc bson.D, path []string, value any) (bson.D, bool, error) {
	idx := mongoMutationPathIndex(doc, path[0])
	if len(path) == 1 {
		if idx < 0 {
			return append(doc, bson.E{Key: path[0], Value: value}), true, nil
		}
		current, err := mongoMutationRaw(doc[idx].Value)
		if err != nil {
			return nil, false, err
		}
		next, err := mongoMutationRaw(value)
		if err != nil {
			return nil, false, err
		}
		if current.Equal(next) {
			return doc, false, nil
		}
		doc[idx].Value = value
		return doc, true, nil
	}
	if idx < 0 {
		nested, changed, err := mongoMutationSetPath(bson.D{}, path[1:], value)
		if err != nil {
			return nil, false, err
		}
		return append(doc, bson.E{Key: path[0], Value: nested}), changed, nil
	}
	nested, err := mongoMutationNestedDocument(doc[idx].Value, path[0])
	if err != nil {
		return nil, false, err
	}
	nested, changed, err := mongoMutationSetPath(nested, path[1:], value)
	if err != nil || !changed {
		return doc, changed, err
	}
	doc[idx].Value = nested
	return doc, true, nil
}

func mongoMutationUnsetPath(doc bson.D, path []string) (bson.D, bool, error) {
	idx := mongoMutationPathIndex(doc, path[0])
	if idx < 0 {
		return doc, false, nil
	}
	if len(path) == 1 {
		return append(doc[:idx:idx], doc[idx+1:]...), true, nil
	}
	nested, err := mongoMutationNestedDocument(doc[idx].Value, path[0])
	if err != nil {
		return nil, false, err
	}
	nested, changed, err := mongoMutationUnsetPath(nested, path[1:])
	if err != nil || !changed {
		return doc, changed, err
	}
	doc[idx].Value = nested
	return doc, true, nil
}

func mongoMutationIncrementPath(doc bson.D, path []string, delta bson.RawValue) (bson.D, bool, error) {
	idx := mongoMutationPathIndex(doc, path[0])
	if len(path) > 1 {
		if idx < 0 {
			nested, changed, err := mongoMutationIncrementPath(bson.D{}, path[1:], delta)
			if err != nil {
				return nil, false, err
			}
			return append(doc, bson.E{Key: path[0], Value: nested}), changed, nil
		}
		nested, err := mongoMutationNestedDocument(doc[idx].Value, path[0])
		if err != nil {
			return nil, false, err
		}
		nested, changed, err := mongoMutationIncrementPath(nested, path[1:], delta)
		if err != nil || !changed {
			return doc, changed, err
		}
		doc[idx].Value = nested
		return doc, true, nil
	}
	if idx < 0 {
		value, err := mongoMutationDecodeValue(delta)
		if err != nil {
			return nil, false, err
		}
		return append(doc, bson.E{Key: path[0], Value: value}), true, nil
	}
	current, err := mongoMutationRaw(doc[idx].Value)
	if err != nil {
		return nil, false, err
	}
	next, err := mongoMutationIncrement(current, delta)
	if err != nil {
		return nil, false, err
	}
	if current.Equal(next) {
		return doc, false, nil
	}
	value, err := mongoMutationDecodeValue(next)
	if err != nil {
		return nil, false, err
	}
	doc[idx].Value = value
	return doc, true, nil
}

func mongoMutationArrayPath(doc bson.D, path []string, values []bson.RawValue, unique bool) (bson.D, bool, error) {
	idx := mongoMutationPathIndex(doc, path[0])
	if len(path) > 1 {
		if idx < 0 {
			nested, changed, err := mongoMutationArrayPath(bson.D{}, path[1:], values, unique)
			if err != nil {
				return nil, false, err
			}
			if !changed {
				return doc, false, nil
			}
			return append(doc, bson.E{Key: path[0], Value: nested}), changed, nil
		}
		nested, err := mongoMutationNestedDocument(doc[idx].Value, path[0])
		if err != nil {
			return nil, false, err
		}
		nested, changed, err := mongoMutationArrayPath(nested, path[1:], values, unique)
		if err != nil || !changed {
			return doc, changed, err
		}
		doc[idx].Value = nested
		return doc, true, nil
	}
	var array bson.A
	if idx >= 0 {
		var ok bool
		array, ok = doc[idx].Value.(bson.A)
		if !ok {
			return nil, false, fmt.Errorf("Mongo gateway %s target must be an array", map[bool]string{true: "$addToSet", false: "$push"}[unique])
		}
	}
	changed := false
	var existingValues []bson.RawValue
	if unique {
		existingValues = make([]bson.RawValue, 0, len(array)+len(values))
		for _, existing := range array {
			existingRaw, err := mongoMutationRaw(existing)
			if err != nil {
				return nil, false, err
			}
			existingValues = append(existingValues, existingRaw)
		}
	}
	for _, raw := range values {
		if unique {
			duplicate := false
			for _, existing := range existingValues {
				if mongoMutationValuesEqual(existing, raw) {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
		}
		value, err := mongoMutationDecodeValue(raw)
		if err != nil {
			return nil, false, err
		}
		array = append(array, value)
		if unique {
			existingValues = append(existingValues, raw)
		}
		changed = true
	}
	if !changed {
		return doc, false, nil
	}
	if idx < 0 {
		return append(doc, bson.E{Key: path[0], Value: array}), true, nil
	}
	doc[idx].Value = array
	return doc, true, nil
}

func applyMongoReplacement(doc, replacement wire.Document) (wire.Document, bool, error) {
	elements, err := validateMongoReplacement(replacement)
	if err != nil {
		return nil, false, err
	}
	oldID, newID := bson.Raw(doc).Lookup("_id"), bson.Raw(replacement).Lookup("_id")
	if !newID.IsZero() && !newID.Equal(oldID) {
		return nil, false, errors.New("Mongo gateway update cannot modify _id")
	}
	if !newID.IsZero() {
		return replacement, !bytes.Equal(doc, replacement), nil
	}
	out := bson.D{{Key: "_id", Value: oldID}}
	for _, elem := range elements {
		key, _ := elem.KeyErr()
		out = append(out, bson.E{Key: key, Value: elem.Value()})
	}
	raw, err := bson.Marshal(out)
	return wire.Document(raw), !bytes.Equal(doc, raw), err
}

func validateMongoReplacement(replacement wire.Document) ([]bson.RawElement, error) {
	elements, err := bson.Raw(replacement).Elements()
	if err != nil {
		return nil, err
	}
	for _, elem := range elements {
		key, err := elem.KeyErr()
		if err != nil {
			return nil, err
		}
		if key != "_id" {
			if err := validateSetFieldName(key); err != nil {
				return nil, err
			}
		}
		if err := elem.Value().Validate(); err != nil {
			return nil, err
		}
	}
	return elements, nil
}

func mongoMutationNumeric(v bson.RawValue) bool {
	return v.Type == bson.TypeInt32 || v.Type == bson.TypeInt64 || v.Type == bson.TypeDouble
}
func mongoMutationInt64(v bson.RawValue) int64 {
	if n, ok := v.Int64OK(); ok {
		return n
	}
	n, _ := v.Int32OK()
	return int64(n)
}
func mongoMutationRaw(v any) (bson.RawValue, error) {
	typ, raw, err := bson.MarshalValue(v)
	return bson.RawValue{Type: typ, Value: raw}, err
}

func mongoMutationIncrement(value, delta bson.RawValue) (bson.RawValue, error) {
	if !mongoMutationNumeric(value) {
		return bson.RawValue{}, errors.New("Mongo gateway $inc target must be numeric and not null")
	}
	if value.Type == bson.TypeDouble || delta.Type == bson.TypeDouble {
		a, _ := value.DoubleOK()
		if value.Type != bson.TypeDouble {
			a = float64(mongoMutationInt64(value))
		}
		b, _ := delta.DoubleOK()
		if delta.Type != bson.TypeDouble {
			b = float64(mongoMutationInt64(delta))
		}
		return mongoMutationRaw(a + b)
	}
	a, b := mongoMutationInt64(value), mongoMutationInt64(delta)
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return bson.RawValue{}, errors.New("Mongo gateway $inc overflow")
	}
	sum := a + b
	if value.Type == bson.TypeInt32 && delta.Type == bson.TypeInt32 && sum >= math.MinInt32 && sum <= math.MaxInt32 {
		return mongoMutationRaw(int32(sum))
	}
	return mongoMutationRaw(sum)
}

type createIndexDefinition struct {
	scalarDef collections.IndexDefinition
	vectorDef collections.VectorIndexDefinition
	textDef   collections.TextIndexDefinition
	vector    bool
	text      bool
}

func parseCreateIndexDefinition(doc wire.Document) (createIndexDefinition, error) {
	// Reject collation and hidden fail-closed until supported.
	for _, option := range []string{"collation", "hidden"} {
		if !bson.Raw(doc).Lookup(option).IsZero() {
			return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes does not support option %q", option)
		}
	}
	keyDoc, err := requiredDocumentField(doc, "key")
	if err != nil {
		return createIndexDefinition{}, err
	}
	elements, err := bson.Raw(keyDoc).Elements()
	if err != nil {
		return createIndexDefinition{}, err
	}
	if len(elements) == 0 || len(elements) > 4 {
		return createIndexDefinition{}, errors.New("Mongo gateway createIndexes supports between one and four scalar key components")
	}
	field, err := elements[0].KeyErr()
	if err != nil {
		return createIndexDefinition{}, err
	}
	if len(elements) == 1 && field == "_id" {
		return createIndexDefinition{}, errors.New("Mongo gateway cannot create the built-in _id index")
	}
	name, namePresent, err := optionalStringFieldWithPresence(doc, "name")
	if err != nil {
		return createIndexDefinition{}, err
	}
	if namePresent && name == "" {
		return createIndexDefinition{}, errors.New("Mongo gateway createIndexes index name cannot be empty")
	}
	indexType, indexTypePresent, err := optionalStringFieldWithPresence(doc, treeDBIndexTypeField)
	if err != nil {
		return createIndexDefinition{}, err
	}
	if indexTypePresent {
		switch indexType {
		case treeDBIndexTypeVector:
			if len(elements) != 1 {
				return createIndexDefinition{}, errors.New("Mongo gateway vector indexes require exactly one key component")
			}
			for _, option := range []string{"sparse", "partialFilterExpression", "expireAfterSeconds"} {
				if !bson.Raw(doc).Lookup(option).IsZero() {
					return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes vector index does not support option %q", option)
				}
			}
			return parseCreateVectorIndexDefinition(doc, field, name, namePresent, elements[0].Value())
		case treeDBIndexTypeText:
			return parseCreateTextIndexDefinition(doc, elements, name, namePresent)
		default:
			return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes index %q on field %q has unsupported %s %q", indexNameOrDefault(name, namePresent, field, ""), field, treeDBIndexTypeField, indexType)
		}
	}

	if isVectorIndexKey(elements[0].Value()) || !bson.Raw(doc).Lookup(treeDBVectorOptionsField).IsZero() {
		return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes vector index on field %q requires %s %q", field, treeDBIndexTypeField, treeDBIndexTypeVector)
	}
	if isAllTextIndexKeys(elements) {
		return parseCreateTextIndexDefinition(doc, elements, name, namePresent)
	}
	components := make([]collections.IndexComponent, 0, len(elements))
	for _, element := range elements {
		componentField, err := element.KeyErr()
		if err != nil {
			return createIndexDefinition{}, err
		}
		direction, ok := mongoIndexDirection(element.Value())
		if !ok {
			return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes index key %q must be 1 or -1", componentField)
		}
		components = append(components, collections.IndexComponent{Field: componentField, Direction: direction})
	}
	if !namePresent {
		name = mongoIndexDefaultName(components)
	}
	unique, err := optionalBoolField(doc, "unique")
	if err != nil {
		return createIndexDefinition{}, err
	}
	sparse, err := optionalBoolField(doc, "sparse")
	if err != nil {
		return createIndexDefinition{}, err
	}
	partialFilter, err := parseMongoPartialFilterExpression(doc)
	if err != nil {
		return createIndexDefinition{}, err
	}
	expireAfterSeconds, err := parseOptionalExpireAfterSeconds(doc)
	if err != nil {
		return createIndexDefinition{}, err
	}
	valueTypeRaw, valueTypePresent, err := optionalStringFieldWithPresence(doc, "treedbValueType")
	if err != nil {
		return createIndexDefinition{}, err
	}
	if !valueTypePresent {
		return createIndexDefinition{scalarDef: collections.IndexDefinition{
			Name:               name,
			Field:              field,
			Components:         components,
			ValueType:          collections.IndexValueBSONOrderedV2,
			Unique:             unique,
			Sparse:             sparse,
			PartialFilter:      partialFilter,
			ExpireAfterSeconds: expireAfterSeconds,
		}}, nil
	}
	if len(components) != 1 || components[0].Direction != collections.IndexDirectionAscending {
		return createIndexDefinition{}, errors.New("Mongo gateway createIndexes treedbValueType indexes require exactly one ascending key component")
	}
	valueType := collections.IndexValueType(valueTypeRaw)
	switch valueType {
	case collections.IndexValueString, collections.IndexValueBool, collections.IndexValueInt64, collections.IndexValueDouble:
	default:
		return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes index %q on field %q has unsupported treedbValueType %q; supported values are string, bool, int64, double", name, field, valueTypeRaw)
	}
	return createIndexDefinition{scalarDef: collections.IndexDefinition{
		Name:               name,
		Field:              field,
		ValueType:          valueType,
		Unique:             unique,
		Sparse:             sparse,
		PartialFilter:      partialFilter,
		ExpireAfterSeconds: expireAfterSeconds,
	}}, nil
}

func parseCreateVectorIndexDefinition(doc wire.Document, field, name string, namePresent bool, keyValue bson.RawValue) (createIndexDefinition, error) {
	if !isVectorIndexKey(keyValue) {
		return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes vector index on field %q requires key value %q", field, treeDBIndexTypeVector)
	}
	if !namePresent {
		name = field + "_vector"
	}
	if unique, err := optionalBoolField(doc, "unique"); err != nil {
		return createIndexDefinition{}, err
	} else if unique {
		return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes vector index %q on field %q does not support unique", name, field)
	}
	if _, present, err := optionalStringFieldWithPresence(doc, "treedbValueType"); err != nil {
		return createIndexDefinition{}, err
	} else if present {
		return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes vector index %q on field %q does not support treedbValueType", name, field)
	}
	options, err := requiredDocumentField(doc, treeDBVectorOptionsField)
	if err != nil {
		return createIndexDefinition{}, err
	}
	optionElements, err := bson.Raw(options).Elements()
	if err != nil {
		return createIndexDefinition{}, err
	}
	seenOptions := make(map[string]struct{}, len(optionElements))
	for _, element := range optionElements {
		key := element.Key()
		switch key {
		case "dimensions", "metric", "m", "efConstruction", "efSearch", "encoding", "quantization", "quantized":
		default:
			return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes vector option %q is unsupported", key)
		}
		if _, seen := seenOptions[key]; seen {
			return createIndexDefinition{}, fmt.Errorf("Mongo gateway createIndexes vector option %q is duplicated", key)
		}
		seenOptions[key] = struct{}{}
	}
	if _, hasQ := seenOptions["quantization"]; hasQ {
		if _, hasQ2 := seenOptions["quantized"]; hasQ2 {
			return createIndexDefinition{}, errors.New("Mongo gateway createIndexes vector options \"quantization\" and \"quantized\" cannot both be specified")
		}
	}
	dimensions, err := requiredPositiveIntField(options, "dimensions")
	if err != nil {
		return createIndexDefinition{}, err
	}
	metric, err := optionalVectorMetricField(options, "metric")
	if err != nil {
		return createIndexDefinition{}, err
	}
	m, err := optionalPositiveIntField(options, "m")
	if err != nil {
		return createIndexDefinition{}, err
	}
	efConstruction, efConstructionPresent, err := optionalPositiveIntFieldWithPresence(options, "efConstruction")
	if err != nil {
		return createIndexDefinition{}, err
	}
	efSearch, err := optionalPositiveIntField(options, "efSearch")
	if err != nil {
		return createIndexDefinition{}, err
	}
	encoding, err := optionalVectorEncodingField(options, "encoding")
	if err != nil {
		return createIndexDefinition{}, err
	}
	quantKey := "quantization"
	if _, hasQ2 := seenOptions["quantized"]; hasQ2 {
		quantKey = "quantized"
	}
	quantizedIndexes, err := optionalVectorQuantizationField(options, quantKey)
	if err != nil {
		return createIndexDefinition{}, err
	}
	// Recognized metrics and encodings remain declarations here. Collection
	// admission decides capability eligibility after the entire request's
	// syntax and index namespace have been validated.
	if m == 0 {
		m = mongoDefaultVectorIndexM
	}
	if efConstruction == 0 {
		efConstruction = mongoDefaultVectorIndexEfConstruction
	}
	if efConstruction < m {
		if efConstructionPresent {
			return createIndexDefinition{}, errors.New("Mongo command field \"efConstruction\" must be >= \"m\"")
		}
		efConstruction = m
	}
	if efSearch == 0 {
		efSearch = mongoDefaultVectorIndexEfSearch
	}
	return createIndexDefinition{
		vector: true,
		vectorDef: collections.VectorIndexDefinition{
			Name:             name,
			Field:            field,
			Strategy:         collections.VectorIndexStrategyColumnGraph,
			Metric:           metric,
			Dimensions:       dimensions,
			M:                m,
			EfConstruction:   efConstruction,
			EfSearch:         efSearch,
			Encoding:         encoding,
			QuantizedIndexes: quantizedIndexes,
		},
	}, nil
}

func indexNameOrDefault(name string, present bool, field string, suffix string) string {
	if present {
		return name
	}
	return field + suffix
}

func optionalStringField(doc wire.Document, key string) (string, error) {
	out, _, err := optionalStringFieldWithPresence(doc, key)
	return out, err
}

func optionalStringFieldWithPresence(doc wire.Document, key string) (string, bool, error) {
	value := bson.Raw(doc).Lookup(key)
	if value.IsZero() {
		return "", false, nil
	}
	out, ok := value.StringValueOK()
	if !ok {
		return "", true, fmt.Errorf("Mongo command field %q must be a string", key)
	}
	return out, true, nil
}

func isAscendingIndexKey(value bson.RawValue) bool {
	if v, ok := value.Int32OK(); ok {
		return v == 1
	}
	if v, ok := value.Int64OK(); ok {
		return v == 1
	}
	if v, ok := value.DoubleOK(); ok {
		return v == 1
	}
	return false
}

func mongoIndexDirection(value bson.RawValue) (collections.IndexDirection, bool) {
	if isAscendingIndexKey(value) {
		return collections.IndexDirectionAscending, true
	}
	if v, ok := value.Int32OK(); ok && v == -1 {
		return collections.IndexDirectionDescending, true
	}
	if v, ok := value.Int64OK(); ok && v == -1 {
		return collections.IndexDirectionDescending, true
	}
	if v, ok := value.DoubleOK(); ok && v == -1 {
		return collections.IndexDirectionDescending, true
	}
	return 0, false
}

func mongoIndexDefaultName(components []collections.IndexComponent) string {
	parts := make([]string, 0, len(components))
	for _, component := range components {
		parts = append(parts, component.Field+map[collections.IndexDirection]string{collections.IndexDirectionAscending: "_1", collections.IndexDirectionDescending: "_-1"}[component.Direction])
	}
	return strings.Join(parts, "_")
}

func isVectorIndexKey(value bson.RawValue) bool {
	key, ok := value.StringValueOK()
	return ok && key == treeDBIndexTypeVector
}

func requiredPositiveIntField(doc wire.Document, key string) (int, error) {
	value, present, err := optionalPositiveIntFieldWithPresence(doc, key)
	if err != nil {
		return 0, err
	}
	if !present {
		return 0, fmt.Errorf("Mongo command missing %q", key)
	}
	return value, nil
}

func optionalPositiveIntField(doc wire.Document, key string) (int, error) {
	value, _, err := optionalPositiveIntFieldWithPresence(doc, key)
	return value, err
}

func optionalPositiveIntFieldWithPresence(doc wire.Document, key string) (int, bool, error) {
	value := bson.Raw(doc).Lookup(key)
	if value.IsZero() {
		return 0, false, nil
	}
	var out int64
	if v, ok := value.Int32OK(); ok {
		out = int64(v)
	} else if v, ok := value.Int64OK(); ok {
		out = v
	} else if v, ok := value.DoubleOK(); ok {
		var integral bool
		out, integral = exactInt64FromFloat64(v)
		if !integral {
			return 0, true, fmt.Errorf("Mongo command field %q must be an integer", key)
		}
	} else {
		return 0, true, fmt.Errorf("Mongo command field %q must be an integer", key)
	}
	if out <= 0 {
		return 0, true, fmt.Errorf("Mongo command field %q must be positive", key)
	}
	if out > math.MaxInt32 {
		return 0, true, fmt.Errorf("Mongo command field %q is out of int32 range", key)
	}
	return int(out), true, nil
}

func optionalVectorMetricField(doc wire.Document, key string) (collections.VectorMetric, error) {
	value, present, err := optionalStringFieldWithPresence(doc, key)
	if err != nil {
		return 0, err
	}
	if !present || value == collections.VectorMetricCosine.String() {
		return collections.VectorMetricCosine, nil
	}
	if value == "" {
		return 0, fmt.Errorf("Mongo command field %q cannot be empty", key)
	}
	switch strings.ToLower(strings.TrimSpace(value)) {
	case collections.VectorMetricCosine.String():
		return collections.VectorMetricCosine, nil
	case collections.VectorMetricL2.String(), "euclidean":
		return collections.VectorMetricL2, nil
	case collections.VectorMetricInnerProduct.String(), "dot", "ip":
		return collections.VectorMetricInnerProduct, nil
	default:
		return 0, fmt.Errorf("Mongo command field %q has unsupported vector metric %q; supported values are cosine, l2, dot, inner_product", key, value)
	}
}

func optionalVectorQuantizationField(doc wire.Document, key string) ([]collections.QuantizedVectorIndexDefinition, error) {
	rawVal := bson.Raw(doc).Lookup(key)
	if rawVal.IsZero() {
		return nil, nil
	}
	var rawTokens []string
	if str, ok := rawVal.StringValueOK(); ok {
		rawTokens = strings.Split(str, ",")
	} else if arr, ok := rawVal.ArrayOK(); ok {
		vals, err := arr.Values()
		if err != nil {
			return nil, fmt.Errorf("Mongo command field %q must be a string or array of strings: %w", key, err)
		}
		for _, v := range vals {
			s, ok := v.StringValueOK()
			if !ok {
				return nil, fmt.Errorf("Mongo command field %q array elements must be strings", key)
			}
			rawTokens = append(rawTokens, s)
		}
	} else {
		return nil, fmt.Errorf("Mongo command field %q must be a string or array of strings", key)
	}
	var defs []collections.QuantizedVectorIndexDefinition
	seen := make(map[string]struct{}, len(rawTokens))
	for _, part := range rawTokens {
		tok := strings.ToLower(strings.TrimSpace(part))
		if tok == "" || tok == "none" {
			continue
		}
		var name, codec string
		switch tok {
		case "scalar_u8", "sq8":
			name = "scalar_u8"
			codec = collections.QuantizedVectorCodecScalarU8
		case "float16", "fp16":
			name = "float16"
			codec = collections.QuantizedVectorCodecFloat16
		case "bfloat16", "bf16":
			name = "bfloat16"
			codec = collections.QuantizedVectorCodecBFloat16
		case "rabitq_1bit", "rabitq":
			name = "rabitq_1bit"
			codec = "rabitq_1bit"
		case "brq_1bit":
			name = "brq_1bit"
			codec = "brq_1bit"
		default:
			return nil, fmt.Errorf("Mongo command field %q has unsupported vector quantization codec %q; supported values are none, scalar_u8, float16, bfloat16, rabitq_1bit, brq_1bit", key, part)
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		defs = append(defs, collections.QuantizedVectorIndexDefinition{
			Name:    name,
			Codec:   codec,
			Version: 1,
		})
	}
	return defs, nil
}

func optionalVectorEncodingField(doc wire.Document, key string) (collections.VectorIndexEncoding, error) {
	value, present, err := optionalStringFieldWithPresence(doc, key)
	if err != nil {
		return 0, err
	}
	if !present || value == collections.VectorIndexEncodingFloat32.String() {
		return collections.VectorIndexEncodingFloat32, nil
	}
	if value == "" {
		return 0, fmt.Errorf("Mongo command field %q cannot be empty", key)
	}
	switch value {
	case collections.VectorIndexEncodingInt8.String():
		return collections.VectorIndexEncodingInt8, nil
	default:
		return 0, fmt.Errorf("Mongo command field %q has unsupported vector encoding %q; supported values are float32, int8", key, value)
	}
}

func mongoCollectionDocument(name string, nameOnly bool) bson.D {
	doc := bson.D{
		{Key: "name", Value: name},
		{Key: "type", Value: "collection"},
	}
	if nameOnly {
		return doc
	}
	return append(doc,
		bson.E{Key: "options", Value: bson.D{}},
		bson.E{Key: "info", Value: bson.D{{Key: "readOnly", Value: false}}},
		bson.E{Key: "idIndex", Value: bson.D{
			{Key: "v", Value: int32(2)},
			{Key: "key", Value: bson.D{{Key: "_id", Value: int32(1)}}},
			{Key: "name", Value: "_id_"},
		}},
	)
}

func mongoIndexDocuments(meta collections.CollectionMeta) bson.A {
	out := bson.A{bson.D{
		{Key: "v", Value: int32(2)},
		{Key: "key", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "name", Value: "_id_"},
	}}
	for _, idx := range meta.Indexes {
		components := idx.Components
		if len(components) == 0 {
			components = []collections.IndexComponent{{Field: idx.Field, Direction: collections.IndexDirectionAscending}}
		}
		key := make(bson.D, 0, len(components))
		for _, component := range components {
			key = append(key, bson.E{Key: component.Field, Value: int32(component.Direction)})
		}
		doc := bson.D{
			{Key: "v", Value: int32(2)},
			{Key: "key", Value: key},
			{Key: "name", Value: idx.Name},
		}
		if idx.ValueType == collections.IndexValueBSONOrderedV2 {
			doc = append(doc, bson.E{Key: "treedbIndexKeyFormat", Value: "bson-ordered-v2"}, bson.E{Key: "treedbIndexKeyVersion", Value: int32(2)})
		} else {
			doc = append(doc, bson.E{Key: "treedbValueType", Value: string(idx.ValueType)})
		}
		if idx.Unique {
			doc = append(doc, bson.E{Key: "unique", Value: true})
		}
		if idx.Sparse {
			doc = append(doc, bson.E{Key: "sparse", Value: true})
		}
		if idx.PartialFilter != nil && len(idx.PartialFilter.Conditions) > 0 {
			doc = append(doc, bson.E{Key: "partialFilterExpression", Value: formatMongoPartialFilterExpression(idx.PartialFilter)})
		}
		if idx.ExpireAfterSeconds != nil {
			doc = append(doc, bson.E{Key: "expireAfterSeconds", Value: *idx.ExpireAfterSeconds})
		}
		out = append(out, doc)
	}
	for _, idx := range meta.VectorIndexes {
		vecOpts := bson.D{
			{Key: "dimensions", Value: int32(idx.Dimensions)},
			{Key: "metric", Value: idx.Metric.String()},
			{Key: "m", Value: int32(idx.M)},
			{Key: "efConstruction", Value: int32(idx.EfConstruction)},
			{Key: "efSearch", Value: int32(idx.EfSearch)},
			{Key: "encoding", Value: idx.Encoding.String()},
		}
		if len(idx.QuantizedIndexes) > 0 {
			codecs := make(bson.A, 0, len(idx.QuantizedIndexes))
			for _, q := range idx.QuantizedIndexes {
				codec := q.Codec
				if codec == "" {
					codec = collections.QuantizedVectorCodecScalarU8
				}
				codecs = append(codecs, codec)
			}
			vecOpts = append(vecOpts, bson.E{Key: "quantization", Value: codecs})
		}
		doc := bson.D{
			{Key: "v", Value: int32(2)},
			{Key: "key", Value: bson.D{{Key: idx.Field, Value: treeDBIndexTypeVector}}},
			{Key: "name", Value: idx.Name},
			{Key: treeDBIndexTypeField, Value: treeDBIndexTypeVector},
			{Key: treeDBVectorOptionsField, Value: vecOpts},
		}
		out = append(out, doc)
	}
	for _, idx := range meta.TextIndexes {
		out = append(out, mongoTextIndexDocument(idx))
	}
	return out
}

func findIndexDefinition(indexes []collections.IndexDefinition, name string) (collections.IndexDefinition, bool) {
	for _, index := range indexes {
		if index.Name == name {
			return index, true
		}
	}
	return collections.IndexDefinition{}, false
}

func dedupeIdenticalIndexDefinitions(defs []collections.IndexDefinition) []collections.IndexDefinition {
	out := make([]collections.IndexDefinition, 0, len(defs))
	for _, def := range defs {
		if existing, ok := findIndexDefinition(out, def.Name); ok && sameIndexDefinition(existing, def) {
			continue
		}
		out = append(out, def)
	}
	return out
}

func findVectorIndexDefinition(indexes []collections.VectorIndexDefinition, name string) (collections.VectorIndexDefinition, bool) {
	for _, index := range indexes {
		if index.Name == name {
			return index, true
		}
	}
	return collections.VectorIndexDefinition{}, false
}

func dedupeIdenticalVectorIndexDefinitions(defs []collections.VectorIndexDefinition) []collections.VectorIndexDefinition {
	out := make([]collections.VectorIndexDefinition, 0, len(defs))
	for _, def := range defs {
		if existing, ok := findVectorIndexDefinition(out, def.Name); ok && reflect.DeepEqual(existing, def) {
			continue
		}
		out = append(out, def)
	}
	return out
}

func sameIndexDefinition(left, right collections.IndexDefinition) bool {
	if left.Name != right.Name ||
		left.ValueType != right.ValueType ||
		left.Unique != right.Unique ||
		left.MultiKey != right.MultiKey ||
		left.Sparse != right.Sparse ||
		!sameExpireAfterSeconds(left.ExpireAfterSeconds, right.ExpireAfterSeconds) ||
		!sameIndexPartialFilter(left.PartialFilter, right.PartialFilter) ||
		left.StoragePolicy != right.StoragePolicy {
		return false
	}
	leftComponents := indexDefinitionComponents(left)
	rightComponents := indexDefinitionComponents(right)
	if len(leftComponents) != len(rightComponents) {
		return false
	}
	for i := range leftComponents {
		if leftComponents[i] != rightComponents[i] {
			return false
		}
	}
	return true
}

// indexDefinitionComponents normalizes the legacy single-field spelling for
// comparisons at the gateway boundary. Collection metadata stores the
// canonical component form, but a repeated createIndexes command can still
// present either representation while a catalog is being upgraded.
func indexDefinitionComponents(def collections.IndexDefinition) []collections.IndexComponent {
	if len(def.Components) != 0 {
		return def.Components
	}
	return []collections.IndexComponent{{Field: def.Field, Direction: collections.IndexDirectionAscending}}
}

func sameVectorIndexDefinition(left, right collections.VectorIndexDefinition) bool {
	return collections.VectorIndexDefinitionsLogicallyEqual(left, right)
}

// Vector-bearing requests must validate every declaration before collection
// admission can refuse a capability. Keep scalar-only requests on their existing
// path, including partial completion when a later scalar index build fails.
func validateCreateIndexesRequestNamesAndPaths(scalarDefs []collections.IndexDefinition, vectorDefs []collections.VectorIndexDefinition) error {
	for _, def := range scalarDefs {
		if err := collections.ValidateIndexName(def.Name); err != nil {
			return fmt.Errorf("invalid index name %q: %w", def.Name, err)
		}
		components := def.Components
		if len(components) == 0 {
			components = []collections.IndexComponent{{Field: def.Field}}
		}
		seen := make(map[string]struct{}, len(components))
		for _, component := range components {
			if err := collections.ValidateIndexPath(component.Field); err != nil {
				return fmt.Errorf("invalid index %q field: %w", def.Name, err)
			}
			if _, duplicate := seen[component.Field]; duplicate {
				return fmt.Errorf("invalid index %q: duplicate component field %q", def.Name, component.Field)
			}
			seen[component.Field] = struct{}{}
		}
	}
	for _, def := range vectorDefs {
		if err := collections.ValidateIndexName(def.Name); err != nil {
			return fmt.Errorf("invalid vector index name %q: %w", def.Name, err)
		}
		if err := collections.ValidateIndexPath(def.Field); err != nil {
			return fmt.Errorf("invalid vector index %q field: %w", def.Name, err)
		}
		for _, part := range strings.Split(def.Field, ".") {
			if strings.TrimSpace(part) == "" {
				return fmt.Errorf("invalid vector index %q field path %q", def.Name, def.Field)
			}
		}
	}
	return nil
}

func validateCreateIndexesRequestDuplicates(scalarDefs []collections.IndexDefinition, vectorDefs []collections.VectorIndexDefinition) error {
	scalarSeen := make(map[string]collections.IndexDefinition, len(scalarDefs))
	for _, def := range scalarDefs {
		if existing, ok := scalarSeen[def.Name]; ok {
			if !sameIndexDefinition(existing, def) {
				return fmt.Errorf("duplicate index %q has conflicting definitions", def.Name)
			}
			continue
		}
		scalarSeen[def.Name] = def
	}
	vectorSeen := make(map[string]collections.VectorIndexDefinition, len(vectorDefs))
	for _, def := range vectorDefs {
		if existing, ok := vectorSeen[def.Name]; ok {
			// Parsed request definitions already have canonical defaults. Compare
			// them without capability validation, which would make identical
			// recognized-but-unsupported declarations appear conflicting.
			if !reflect.DeepEqual(existing, def) {
				return fmt.Errorf("duplicate vector index %q has conflicting definitions", def.Name)
			}
			continue
		}
		vectorSeen[def.Name] = def
	}
	return nil
}

func validateCreateIndexesCrossKindNames(meta collections.CollectionMeta, scalarDefs []collections.IndexDefinition, vectorDefs []collections.VectorIndexDefinition) error {
	scalarNames := make(map[string]struct{}, len(meta.Indexes)+len(scalarDefs))
	for _, def := range meta.Indexes {
		scalarNames[def.Name] = struct{}{}
	}
	for _, def := range scalarDefs {
		scalarNames[def.Name] = struct{}{}
	}
	for _, def := range meta.VectorIndexes {
		if _, ok := scalarNames[def.Name]; ok {
			return fmt.Errorf("index name %q conflicts between scalar and vector indexes", def.Name)
		}
	}
	for _, def := range vectorDefs {
		if _, ok := scalarNames[def.Name]; ok {
			return fmt.Errorf("index name %q conflicts between scalar and vector indexes", def.Name)
		}
	}
	return nil
}

func validateCreateIndexesExistingVectorDefinitions(meta collections.CollectionMeta, vectorDefs []collections.VectorIndexDefinition) error {
	for _, def := range vectorDefs {
		existing, ok := findVectorIndexDefinition(meta.VectorIndexes, def.Name)
		if ok && !sameVectorIndexDefinition(existing, def) {
			return fmt.Errorf("vector index %q already exists with a different definition", def.Name)
		}
	}
	return nil
}

func classifyDropIndexNames(meta collections.CollectionMeta, names []string) ([]string, []string, []string, error) {
	scalarNames := make([]string, 0, len(names))
	vectorNames := make([]string, 0, len(names))
	textNames := make([]string, 0, len(names))
	for _, indexName := range names {
		if indexName == "_id_" {
			return nil, nil, nil, errors.New("cannot drop _id index")
		}
		if _, ok := findIndexDefinition(meta.Indexes, indexName); ok {
			scalarNames = append(scalarNames, indexName)
			continue
		}
		if _, ok := findVectorIndexDefinition(meta.VectorIndexes, indexName); ok {
			vectorNames = append(vectorNames, indexName)
			continue
		}
		if _, ok := findTextIndexDefinition(meta.TextIndexes, indexName); ok {
			textNames = append(textNames, indexName)
			continue
		}
		return nil, nil, nil, collections.ErrIndexNotFound
	}
	return scalarNames, vectorNames, textNames, nil
}

func dropIndexNames(command wire.Document) ([]string, bool, error) {
	value := bson.Raw(command).Lookup("index")
	if value.IsZero() {
		return nil, false, errors.New("Mongo command missing \"index\"")
	}
	if name, ok := value.StringValueOK(); ok {
		if name == "*" {
			return nil, true, nil
		}
		return []string{name}, false, nil
	}
	array, ok := value.ArrayOK()
	if !ok {
		return nil, false, errors.New("Mongo command field \"index\" must be a string or array")
	}
	values, err := array.Values()
	if err != nil {
		return nil, false, err
	}
	if len(values) == 0 {
		return nil, false, errors.New("Mongo command field \"index\" must not be empty")
	}
	names := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for i, value := range values {
		name, ok := value.StringValueOK()
		if !ok {
			return nil, false, fmt.Errorf("Mongo command field \"index\"[%d] must be a string", i)
		}
		if name == "*" {
			return nil, true, nil
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	return names, false, nil
}

func parseSetDocument(doc bson.Raw) (map[string]bson.RawValue, []string, error) {
	return parseSetDocumentWithValueValidator(doc, validateSupportedValue)
}

func parseBSONSetDocument(doc bson.Raw) (map[string]bson.RawValue, []string, error) {
	return parseSetDocumentWithValueValidator(doc, func(path string, value bson.RawValue) error {
		if err := value.Validate(); err != nil {
			return fmt.Errorf("Mongo document field %q is not a valid BSON value: %w", path, err)
		}
		return nil
	})
}

func parseSetDocumentWithValueValidator(doc bson.Raw, validateValue func(string, bson.RawValue) error) (map[string]bson.RawValue, []string, error) {
	elements, err := doc.Elements()
	if err != nil {
		return nil, nil, err
	}
	order := make([]string, 0, len(elements))
	seen := make(map[string]struct{}, len(elements))
	sets := make(map[string]bson.RawValue, len(elements))
	for _, elem := range elements {
		key, err := elem.KeyErr()
		if err != nil {
			return nil, nil, err
		}
		if err := validateSetFieldName(key); err != nil {
			return nil, nil, err
		}
		value := elem.Value()
		if err := validateValue(key, value); err != nil {
			return nil, nil, err
		}
		if _, ok := seen[key]; !ok {
			order = append(order, key)
			seen[key] = struct{}{}
		}
		sets[key] = value
	}
	return sets, order, nil
}

func parseSetFieldNames(doc bson.Raw) ([]string, error) {
	elements, err := doc.Elements()
	if err != nil {
		return nil, err
	}
	return parseSetFieldNamesFromElements(elements)
}

func parseSetFieldNamesFromElements(elements []bson.RawElement) ([]string, error) {
	order := make([]string, 0, len(elements))
	seen := make(map[string]struct{}, len(elements))
	for _, elem := range elements {
		key, err := elem.KeyErr()
		if err != nil {
			return nil, err
		}
		if err := validateSetFieldName(key); err != nil {
			return nil, err
		}
		if _, ok := seen[key]; !ok {
			order = append(order, key)
			seen[key] = struct{}{}
		}
	}
	return order, nil
}

func validateSetFieldName(key string) error {
	if key == "" {
		return errors.New("Mongo gateway $set field name cannot be empty")
	}
	if key == "_id" {
		return errors.New("Mongo gateway update cannot modify _id")
	}
	if strings.Contains(key, ".") {
		return errors.New("Mongo gateway $set currently supports top-level fields only")
	}
	if strings.HasPrefix(key, "$") {
		return errors.New("Mongo gateway $set field names cannot start with $")
	}
	return nil
}

// EncodePrimaryKey encodes a MongoDB _id value into the canonical TreeDB
// collection primary key used by the Mongo gateway.
func EncodePrimaryKey(value bson.RawValue) ([]byte, error) {
	return encodePrimaryKeyInto(nil, value)
}

func encodePrimaryKeyInto(dst []byte, value bson.RawValue) ([]byte, error) {
	if value.IsZero() {
		return nil, errors.New("Mongo document _id is required")
	}
	if value.Type == bson.TypeArray {
		return nil, errors.New("Mongo document _id cannot be an array")
	}
	if err := value.Validate(); err != nil {
		return nil, err
	}
	need := 2 + len(value.Value)
	var key []byte
	if cap(dst) >= need {
		key = dst[:0]
	} else {
		key = make([]byte, 0, need)
	}
	key = append(key, primaryKeyPrefixBSONValue, byte(value.Type))
	key = append(key, value.Value...)
	return key, nil
}

func encodePrimaryKey(value bson.RawValue) ([]byte, error) {
	return EncodePrimaryKey(value)
}

func validateSupportedDocument(doc bson.Raw) error {
	return validateSupportedDocumentAt("", doc)
}

func validateSupportedDocumentAt(prefix string, doc bson.Raw) error {
	elements, err := doc.Elements()
	if err != nil {
		return err
	}
	for _, elem := range elements {
		key, err := elem.KeyErr()
		if err != nil {
			return err
		}
		path := key
		if prefix != "" {
			path = prefix + "." + key
		}
		if err := validateSupportedValue(path, elem.Value()); err != nil {
			return err
		}
	}
	return nil
}

func validateSupportedValue(path string, value bson.RawValue) error {
	switch value.Type {
	case bson.TypeDouble, bson.TypeString, bson.TypeObjectID, bson.TypeBoolean, bson.TypeNull, bson.TypeInt32, bson.TypeInt64:
		return value.Validate()
	case bson.TypeEmbeddedDocument:
		doc, ok := value.DocumentOK()
		if !ok {
			return fmt.Errorf("Mongo document field %q is not a valid embedded document", path)
		}
		return validateSupportedDocumentAt(path, doc)
	case bson.TypeArray:
		array, ok := value.ArrayOK()
		if !ok {
			return fmt.Errorf("Mongo document field %q is not a valid array", path)
		}
		values, err := array.Values()
		if err != nil {
			return err
		}
		for i, item := range values {
			if err := validateSupportedValue(fmt.Sprintf("%s.%d", path, i), item); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("Mongo document field %q uses unsupported BSON type %s", path, value.Type)
	}
}

func commandError(code int32, codeName, message string) (wire.Document, error) {
	return commandErrorWithFields(code, codeName, message, nil)
}

func commandErrorWithFields(code int32, codeName, message string, fields bson.D) (wire.Document, error) {
	message = strings.TrimSpace(message)
	if message == "" {
		message = codeName
	}
	doc := bson.D{
		{Key: "ok", Value: 0.0},
		{Key: "errmsg", Value: message},
		{Key: "code", Value: code},
		{Key: "codeName", Value: codeName},
	}
	for _, field := range fields {
		if field.Key != "" {
			doc = append(doc, field)
		}
	}
	return marshalDocument(doc)
}
