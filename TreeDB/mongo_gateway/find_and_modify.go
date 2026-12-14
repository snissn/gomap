package mongogateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func (s *Server) findAndModifyResponse(ctx context.Context, command wire.Document) (wire.Document, error) {
	if doc, rejected, err := rejectUnsupportedReadConcern(command); rejected {
		return doc, err
	}
	if s.clusterSubmitterConfigured() {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway cluster findAndModify is not supported")
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	if doc, rejected, err := rejectTransactionalCommand(command, "findAndModify"); rejected {
		return doc, err
	}
	if err := validateFindAndModifyCommand(command); err != nil {
		return mongoClusterRouteCommandError(err)
	}
	collection, err := commandString(command, "findAndModify")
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
	query, err := commandOptionalDocument(command, "query")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	remove, err := optionalBoolField(command, "remove")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	sortDoc, err := commandOptionalDocument(command, "sort")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	var sortSpec findSort
	if len(sortDoc) > 0 {
		sortSpec, err = parseFindSortDocument(sortDoc)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
	}
	upsert, err := optionalBoolField(command, "upsert")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	newImage, err := optionalBoolField(command, "new")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	fields, err := commandOptionalDocument(command, "fields")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	projection, err := compileProjection(fields)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	maxResponseLen := s.findAndModifyMaxResponseLength(command)
	if remove {
		if !bson.Raw(command).Lookup("update").IsZero() {
			return commandError(commandCodeBadValue, "BadValue", "Mongo gateway findAndModify cannot specify both remove and update")
		}
		if upsert || newImage {
			return commandError(commandCodeBadValue, "BadValue", "Mongo gateway findAndModify remove cannot be combined with upsert or new")
		}
		return s.findAndModifyRemoveResponse(name, query, sortSpec, projection, maxResponseLen)
	}
	update, err := requiredDocumentField(command, "update")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if len(query) == 0 {
		query = emptyBSONDocument
	}
	item, err := parseMongoUpdateFieldsInto(0, query, update, false, upsert, nil, nil)
	if err != nil {
		return mongoUpdateParseCommandError(err)
	}
	if len(item.elemMatchPreds) > 0 {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway findAndModify does not support $elemMatch filter predicates")
	}
	if sortSpec.field != "" || len(sortSpec.terms) > 0 {
		item.plan.sort = sortSpec
		item.plan = finalizeFindPlan(item.plan)
	}
	item.selector = s
	col, err := s.openCollectionForMutation(name)
	var releaseColdCollection func()
	defer func() {
		if releaseColdCollection != nil {
			releaseColdCollection()
		}
	}()
	if errors.Is(err, collections.ErrCollectionNotFound) {
		if !upsert {
			return marshalFindAndModifyResponse(nil, false, false, bson.RawValue{}, projection)
		}
		if err := s.validateMongoMissingCollectionFirstUpsert([]mongoUpdateItem{item}); err != nil {
			return mongoUpdateWriteCommandError(err)
		}
		if err := preflightFindAndModifyUpsertResponse(item, newImage, projection, maxResponseLen); err != nil {
			return mongoUpdateWriteCommandError(err)
		}
		col, releaseColdCollection, err = s.openOrCreateCollectionForFirstWrite(name)
	}
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	before, after, matched, err := s.findAndModifyExisting(col, item, newImage, projection, maxResponseLen)
	if err != nil {
		return mongoUpdateWriteCommandError(err)
	}
	if !matched && upsert {
		doc, err := mongoUpsertDocument(item)
		if err != nil {
			return mongoUpdateWriteCommandError(err)
		}
		key, stored, err := prepareInsertDocument(doc, col.MetaView().Options.DocumentFormat)
		if err != nil {
			return mongoUpdateWriteCommandError(err)
		}
		if !bytes.Equal(key, item.key) {
			return mongoUpdateWriteCommandError(errors.New("Mongo gateway update cannot modify _id"))
		}
		if err := validateFindAndModifyResponse(func() wire.Document {
			if newImage {
				return doc
			}
			return nil
		}(), false, true, item.id, projection, maxResponseLen); err != nil {
			return mongoUpdateWriteCommandError(err)
		}
		if s.findAndModifyBeforeUpsertInsertHook != nil {
			s.findAndModifyBeforeUpsertInsertHook()
		}
		if _, err := col.Insert(key, stored); err != nil {
			if !errors.Is(err, collections.ErrDocumentExists) {
				return mongoUpdateWriteCommandError(err)
			}
			response, err := s.findAndModifyAfterInsertConflictWithLimit(col, item, newImage, projection, maxResponseLen)
			if err != nil {
				return mongoUpdateWriteCommandError(err)
			}
			return response, nil
		}
		if !newImage {
			doc = nil
		}
		return marshalFindAndModifyResponse(doc, false, true, item.id, projection)
	}
	if !matched {
		return marshalFindAndModifyResponse(nil, false, false, bson.RawValue{}, projection)
	}
	if newImage {
		before = after
	}
	return marshalFindAndModifyResponse(before, true, false, bson.RawValue{}, projection)
}

// preflightFindAndModifyUpsertResponse is the only response admission that
// may run before catalog creation: an absent exact-ID upsert's response image
// is deterministic from the already parsed command. Existing-document images
// are admitted inside Collection.Update so the checked image and publication
// share one atomic callback.
func preflightFindAndModifyUpsertResponse(item mongoUpdateItem, newImage bool, projection compiledProjection, maxMessageLength int32) error {
	doc, err := mongoUpsertDocument(item)
	if err != nil {
		return err
	}
	if !newImage {
		doc = nil
	}
	return validateFindAndModifyResponse(doc, false, true, item.id, projection, maxMessageLength)
}

func projectionIsEmpty(p compiledProjection) bool {
	return !p.present || (p.mode == projectionNone && !p.idSpecified)
}

func findAndModifyResponseFastLen(value wire.Document, upserted bool, id bson.RawValue) int {
	// Outer document: 4-byte length + 1-byte terminator.
	// "lastErrorObject": 1 (type) + 15 (key) + 1 (nul) + leoLen
	//   leoLen: 5 (doc) + 7 ("n" int32) + 18 ("updatedExisting" bool) [+ 10 + len(id.Value) ("upserted")]
	// "value": 1 (type) + 5 (key) + 1 (nul) [+ len(value) if non-nil]
	// "ok": 1 (type) + 2 (key) + 1 (nul) + 8 (float64) = 12
	respLen := 5 + 17 + 30 + 7 + 12
	if upserted {
		respLen += 10 + len(id.Value)
	}
	if value != nil {
		respLen += len(value)
	}
	return respLen
}

func validateFindAndModifyResponse(value wire.Document, updatedExisting, upserted bool, id bson.RawValue, projection compiledProjection, maxMessageLength int32) error {
	var respLen int
	if projectionIsEmpty(projection) {
		respLen = findAndModifyResponseFastLen(value, upserted, id)
	} else {
		response, err := marshalFindAndModifyResponse(value, updatedExisting, upserted, id, projection)
		if err != nil {
			return err
		}
		respLen = len(response)
	}
	// OP_MSG is a fixed 16-byte header, four flag bytes, one kind-0 section
	// discriminator, and the already validated BSON response. Avoid allocating
	// a potentially huge temporary message merely to reject it by size.
	if wire.HeaderLen+4+1+respLen > int(maxMessageLength) {
		// Keep the known pre-mutation rejection representable at the gateway's
		// minimum response envelope as well.
		return errors.New("findAndModify response too large")
	}
	return nil
}

func findAndModifyUpdatedImage(col *collections.Collection, item mongoUpdateItem, before wire.Document) (wire.Document, error) {
	var (
		updated wire.Document
		err     error
	)
	if item.pureSet && normalizedMongoUpdateDocumentFormat(col) == collections.DocumentFormatBSON && item.bsonSetFieldsOK {
		updated, _, err = applyBSONSetUpdate(before, item.bsonSetFields)
	} else if item.pureSet {
		updated, _, err = applySetUpdate(before, item.updateDoc)
	} else {
		updated, _, err = applyMongoMutationWithContext(before, item.mutation, false, item.plan, item.elemMatchPreds)
	}
	if err != nil {
		return nil, err
	}
	updatedKey, _, err := prepareInsertDocument(updated, col.MetaView().Options.DocumentFormat)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(updatedKey, item.key) {
		return nil, errors.New("Mongo gateway update cannot modify _id")
	}
	return updated, nil
}

func (s *Server) findAndModifyMaxResponseLength(command wire.Document) int32 {
	maxLen := s.maxMessageLength()
	if !s.clusterSubmitterConfigured() {
		if _, isRetry := extractRetryWriteKey(command); isRetry {
			if limit := int32(wire.HeaderLen + 4 + 1 + retryWriteCacheMaxReplyBytes); limit < maxLen {
				maxLen = limit
			}
		}
	}
	return maxLen
}

func (s *Server) findAndModifyAfterInsertConflict(col *collections.Collection, item mongoUpdateItem, newImage bool, projection compiledProjection) (wire.Document, error) {
	return s.findAndModifyAfterInsertConflictWithLimit(col, item, newImage, projection, s.maxMessageLength())
}

func (s *Server) findAndModifyAfterInsertConflictWithLimit(col *collections.Collection, item mongoUpdateItem, newImage bool, projection compiledProjection, maxResponseLen int32) (wire.Document, error) {
	before, after, matched, err := s.findAndModifyExisting(col, item, newImage, projection, maxResponseLen)
	if err != nil {
		return nil, err
	}
	if !matched {
		return nil, errors.New("Mongo gateway findAndModify upsert lost concurrent insert")
	}
	if newImage {
		before = after
	}
	return marshalFindAndModifyResponse(before, true, false, bson.RawValue{}, projection)
}

func validateFindAndModifyCommand(command wire.Document) error {
	if len(command) < 5 {
		_, err := bson.Raw(command).Elements()
		return err
	}
	size := int(int32(binary.LittleEndian.Uint32(command[:4])))
	if size != len(command) || command[size-1] != 0 {
		_, err := bson.Raw(command).Elements()
		return err
	}
	rem := command[4 : size-1]
	checkedRemove := false
	for len(rem) > 0 {
		elem, next, ok := bsoncore.ReadElement(rem)
		if !ok || len(elem) < 2 {
			_, err := bson.Raw(command).Elements()
			return err
		}
		nul := bytes.IndexByte(elem[1:], 0)
		if nul < 0 {
			_, err := bson.Raw(command).Elements()
			return err
		}
		key := string(elem[1 : 1+nul])
		if !isMongoCommandMetadataField(key) {
			switch key {
			case "remove":
				if !checkedRemove {
					checkedRemove = true
					val := elem[2+nul:]
					if bsoncore.Type(elem[0]) != bsoncore.TypeBoolean || len(val) != 1 || val[0] > 1 {
						return fmt.Errorf("Mongo command field %q must be a boolean", "remove")
					}
				}
			case "findAndModify", "query", "update", "new", "upsert", "fields", "sort", "txnNumber", "stmtId", "stmtIds", "startTransaction", "autocommit":
			default:
				return fmt.Errorf("Mongo gateway findAndModify does not support option %q", key)
			}
		}
		rem = next
	}
	return nil
}

func (s *Server) findAndModifyRemoveResponse(name string, query wire.Document, sortSpec findSort, projection compiledProjection, maxResponseLen int32) (wire.Document, error) {
	var (
		predicates  []findPredicate
		orBranches  [][]findPredicate
		norBranches [][]findPredicate
		err         error
	)
	if len(query) != 0 && !(len(query) == 5 && query[0] == 5 && query[1] == 0 && query[2] == 0 && query[3] == 0 && query[4] == 0) {
		predicates, orBranches, norBranches, err = parseFindFilter(query)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
	}
	col, err := s.openCollectionCached(name)
	if errors.Is(err, collections.ErrCollectionNotFound) {
		return marshalFindAndModifyRemoveResponse(nil, false, projection)
	}
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	plan := finalizeFindPlan(findPlan{
		predicates:  predicates,
		orBranches:  orBranches,
		norBranches: norBranches,
		sort:        sortSpec,
		limit:       1,
	})
	format := col.MetaView().Options.DocumentFormat
	isBSON := format == collections.DocumentFormatBSON
	unconditional := isUnconditionalFindPlan(plan)
	emptyProj := projectionIsEmpty(projection)
	for attempt := 0; attempt < mongoFilterWriteMaxAttempts; attempt++ {
		key, found, err := s.selectFindAndModifyCandidateKey(col, plan)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		if !found {
			return marshalFindAndModifyRemoveResponse(nil, false, projection)
		}
		if s.filterWriteSelectedHook != nil {
			s.filterWriteSelectedHook()
		}
		var decoder findDocumentDecoder
		if !isBSON {
			decoder, err = newFindDocumentDecoder(col, format)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
		}
		var (
			predicateMatched bool
			resp             wire.Document
		)
		deleted, delErr := col.DeleteDocumentIf(key, func(stored []byte) (bool, error) {
			predicateMatched = false
			resp = nil
			var raw wire.Document
			if isBSON {
				raw = wire.Document(stored)
			} else {
				var decErr error
				raw, decErr = decoder.decode(stored)
				if decErr != nil {
					return false, decErr
				}
			}
			if !unconditional {
				match, err := documentMatchesPlan(raw, plan)
				if err != nil || !match {
					return false, err
				}
			}
			if emptyProj {
				if wire.HeaderLen+4+1+findAndModifyRemoveResponseFastLen(raw) > int(maxResponseLen) {
					return false, errors.New("findAndModify response too large")
				}
				candidateResp, err := marshalFindAndModifyRemoveResponseFast(raw, true)
				if err != nil {
					return false, err
				}
				predicateMatched = true
				resp = candidateResp
				return true, nil
			}
			candidateResp, err := marshalFindAndModifyRemoveResponse(raw, true, projection)
			if err != nil {
				return false, err
			}
			if wire.HeaderLen+4+1+len(candidateResp) > int(maxResponseLen) {
				return false, errors.New("findAndModify response too large")
			}
			predicateMatched = true
			resp = candidateResp
			return true, nil
		})
		if !isBSON {
			_ = decoder.Close()
		}
		if delErr != nil {
			return commandError(commandCodeBadValue, "BadValue", delErr.Error())
		}
		if deleted && predicateMatched {
			return resp, nil
		}
	}
	return commandError(commandCodeBadValue, "BadValue", fmt.Sprintf("Mongo gateway findAndModify remove exceeded %d predicate-drift retries", mongoFilterWriteMaxAttempts))
}

func findAndModifyRemoveResponseFastLen(value wire.Document) int {
	// Outer document: 4-byte length + 1-byte terminator = 5.
	// "lastErrorObject": 1 (type) + 15 (key) + 1 (nul) + 12 (leo doc: 5 + 7 ("n" int32)) = 29.
	// "value": 1 (type) + 5 (key) + 1 (nul) [+ len(value) if non-nil] = 7 [+ len(value)].
	// "ok": 1 (type) + 2 (key) + 1 (nul) + 8 (float64) = 12.
	respLen := 5 + 29 + 7 + 12
	if value != nil {
		respLen += len(value)
	}
	return respLen
}

func marshalFindAndModifyRemoveResponseFast(value wire.Document, removed bool) (wire.Document, error) {
	n := int32(0)
	if removed {
		n = 1
	}
	buf := make([]byte, 0, findAndModifyRemoveResponseFastLen(value))
	idx, buf := bsoncore.AppendDocumentStart(buf)
	var leoIdx int32
	leoIdx, buf = bsoncore.AppendDocumentElementStart(buf, "lastErrorObject")
	buf = bsoncore.AppendInt32Element(buf, "n", n)
	var err error
	buf, err = bsoncore.AppendDocumentEnd(buf, leoIdx)
	if err != nil {
		return nil, err
	}
	if value != nil {
		buf = bsoncore.AppendDocumentElement(buf, "value", value)
	} else {
		buf = bsoncore.AppendNullElement(buf, "value")
	}
	buf = bsoncore.AppendDoubleElement(buf, "ok", 1.0)
	buf, err = bsoncore.AppendDocumentEnd(buf, idx)
	if err != nil {
		return nil, err
	}
	return wire.Document(buf), nil
}

func marshalFindAndModifyRemoveResponse(value wire.Document, removed bool, projection compiledProjection) (wire.Document, error) {
	if projectionIsEmpty(projection) {
		return marshalFindAndModifyRemoveResponseFast(value, removed)
	}
	var output any
	if value != nil {
		var err error
		output, err = projectDocumentWithProjection(value, projection)
		if err != nil {
			return nil, err
		}
	}
	n := int32(0)
	if removed {
		n = 1
	}
	return marshalDocument(bson.D{
		{Key: "lastErrorObject", Value: bson.D{{Key: "n", Value: n}}},
		{Key: "value", Value: output},
		{Key: "ok", Value: 1.0},
	})
}

func (s *Server) findAndModifyExisting(col *collections.Collection, item mongoUpdateItem, newImage bool, projection compiledProjection, maxResponseLen int32) (before, after wire.Document, matched bool, err error) {
	if !item.exactID {
		if item.selector == nil {
			return nil, nil, false, errors.New("Mongo gateway filter findAndModify has no selector")
		}
		return item.selector.findAndModifyFilterExisting(col, item, newImage, projection, maxResponseLen)
	}
	format := normalizedMongoUpdateDocumentFormat(col)
	var (
		materializer *collections.StoredDocumentJSONMaterializer
		fastPlan     rawBSONSetIncPlan
		hasFastPlan  bool
	)
	if format == collections.DocumentFormatBSON {
		fastPlan, hasFastPlan = buildRawBSONSetIncPlan(item)
	} else {
		materializer, err = storedDocumentMaterializerForCollection(col)
		if err != nil {
			return nil, nil, false, err
		}
		if materializer != nil {
			defer materializer.Close()
		}
	}
	matched, _, err = col.Update(item.key, func(stored []byte) ([]byte, bool, error) {
		before = nil
		after = nil
		raw, err := storedDocumentToBSONWithFormat(col, format, materializer, stored)
		if err != nil {
			return nil, false, err
		}
		matched = true
		if !newImage {
			before = bytes.Clone(raw)
		}
		if hasFastPlan {
			updated, changed, fallback, err := applyRawBSONSetInc(stored, &fastPlan)
			if err != nil {
				return nil, false, err
			}
			if !fallback {
				var value wire.Document
				if newImage {
					if changed {
						after = wire.Document(updated)
					} else {
						after = bytes.Clone(raw)
					}
					value = after
				} else {
					value = before
				}
				if s.findAndModifyExactAdmissionHook != nil {
					s.findAndModifyExactAdmissionHook()
				}
				if err := validateFindAndModifyResponse(value, true, false, bson.RawValue{}, projection, maxResponseLen); err != nil {
					return nil, false, err
				}
				if !changed {
					return nil, false, nil
				}
				return updated, true, nil
			}
		}
		var updated wire.Document
		var changed bool
		if item.pureSet && format == collections.DocumentFormatBSON && item.bsonSetFieldsOK {
			updated, changed, err = applyBSONSetUpdate(raw, item.bsonSetFields)
		} else if item.pureSet {
			updated, changed, err = applySetUpdate(raw, item.updateDoc)
		} else {
			updated, changed, err = applyMongoMutationWithContext(raw, item.mutation, false, item.plan, item.elemMatchPreds)
		}
		if err != nil {
			return nil, false, err
		}
		updatedKey, encoded, err := prepareInsertDocument(updated, format)
		if err != nil {
			return nil, false, err
		}
		if !bytes.Equal(updatedKey, item.key) {
			return nil, false, errors.New("Mongo gateway update cannot modify _id")
		}
		value := before
		if newImage {
			after = bytes.Clone(updated)
			value = after
		}
		if s.findAndModifyExactAdmissionHook != nil {
			s.findAndModifyExactAdmissionHook()
		}
		// This runs in the same conditional mutation callback as the actual
		// materialization. A concurrent larger before/after image therefore
		// fails before changed=true can publish a document or command-WAL root.
		if err := validateFindAndModifyResponse(value, true, false, bson.RawValue{}, projection, maxResponseLen); err != nil {
			return nil, false, err
		}
		if !changed {
			return nil, false, nil
		}
		return encoded, true, nil
	})
	return finalizeFindAndModifyImages(before, after, matched, err)
}

func finalizeFindAndModifyImages(before, after wire.Document, matched bool, err error) (wire.Document, wire.Document, bool, error) {
	if err != nil || !matched {
		return nil, nil, matched, err
	}
	return before, after, matched, nil
}

func marshalFindAndModifyResponseFast(value wire.Document, updatedExisting, upserted bool, id bson.RawValue) (wire.Document, error) {
	n := int32(0)
	if updatedExisting || upserted {
		n = 1
	}
	buf := make([]byte, 0, findAndModifyResponseFastLen(value, upserted, id))
	idx, buf := bsoncore.AppendDocumentStart(buf)
	var leoIdx int32
	leoIdx, buf = bsoncore.AppendDocumentElementStart(buf, "lastErrorObject")
	buf = bsoncore.AppendInt32Element(buf, "n", n)
	buf = bsoncore.AppendBooleanElement(buf, "updatedExisting", updatedExisting)
	if upserted {
		buf = bsoncore.AppendValueElement(buf, "upserted", bsoncore.Value{Type: bsoncore.Type(id.Type), Data: id.Value})
	}
	var err error
	buf, err = bsoncore.AppendDocumentEnd(buf, leoIdx)
	if err != nil {
		return nil, err
	}
	if value != nil {
		buf = bsoncore.AppendDocumentElement(buf, "value", value)
	} else {
		buf = bsoncore.AppendNullElement(buf, "value")
	}
	buf = bsoncore.AppendDoubleElement(buf, "ok", 1.0)
	buf, err = bsoncore.AppendDocumentEnd(buf, idx)
	if err != nil {
		return nil, err
	}
	return wire.Document(buf), nil
}

func marshalFindAndModifyResponse(value wire.Document, updatedExisting, upserted bool, id bson.RawValue, projection compiledProjection) (wire.Document, error) {
	if projectionIsEmpty(projection) {
		return marshalFindAndModifyResponseFast(value, updatedExisting, upserted, id)
	}
	var output any
	if value != nil {
		var err error
		output, err = projectDocumentWithProjection(value, projection)
		if err != nil {
			return nil, err
		}
	}
	last := bson.D{{Key: "n", Value: int32(0)}, {Key: "updatedExisting", Value: updatedExisting}}
	if updatedExisting || upserted {
		last[0].Value = int32(1)
	}
	if upserted {
		last = append(last, bson.E{Key: "upserted", Value: id})
	}
	return marshalDocument(bson.D{{Key: "lastErrorObject", Value: last}, {Key: "value", Value: output}, {Key: "ok", Value: 1.0}})
}
