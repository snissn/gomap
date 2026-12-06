package mongogateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	commandCodeInvalidResumeToken      int32 = 260
	commandCodeChangeStreamHistoryLost int32 = 286
	commandCodeBSONObjectTooLarge      int32 = 10334
)

var errChangeStreamEventTooLarge = errors.New("change stream event document exceeds maximum response size")

type mongoChangeStreamStage struct {
	isMatch   bool
	matchPlan findPlan
	proj      compiledProjection
}

type mongoChangeStreamCursor struct {
	mu                    sync.Mutex
	collections           *collections.CollectionManager
	stream                *collections.ChangeStream
	multiGroup            *multiGroupChangeStream
	stages                []mongoChangeStreamStage
	dbWide                bool
	dbName                string
	collectionName        string
	lastToken             collections.ChangeResumeToken
	lastCompositeToken    CompositeResumeToken
	pendingEvent          collections.ChangeEvent
	pendingCompositeToken CompositeResumeToken
	hasPendingEvent       bool
	invalidated           bool
	closed                atomic.Bool
}

func (s *Server) maxChangeStreamBatchBytes() int {
	maxMsg := int(s.maxMessageLength())
	if maxMsg <= 0 || maxMsg > wire.DefaultMaxMessageLength {
		maxMsg = wire.DefaultMaxMessageLength
	}
	if maxMsg > defaultMaxBSONObjectSize {
		maxMsg = defaultMaxBSONObjectSize
	}
	budget := maxMsg - findBatchResponseReserveBytes
	if budget < 0 {
		return 0
	}
	return budget
}

func (c *mongoChangeStreamCursor) close() {
	if c == nil || !c.closed.CompareAndSwap(false, true) {
		return
	}
	if c.stream != nil {
		_ = c.stream.Close()
	}
	if c.multiGroup != nil {
		_ = c.multiGroup.Close()
	}
}

func isChangeStreamPipeline(pipeline []wire.Document) bool {
	if len(pipeline) == 0 {
		return false
	}
	return !bson.Raw(pipeline[0]).Lookup("$changeStream").IsZero()
}

func isAggregateDatabaseTarget(command wire.Document) bool {
	val := bson.Raw(command).Lookup("aggregate")
	switch val.Type {
	case bson.TypeInt32:
		return val.Int32() == 1
	case bson.TypeInt64:
		return val.Int64() == 1
	case bson.TypeDouble:
		return val.Double() == 1
	default:
		return false
	}
}

func parseResumeTokenField(doc bson.Raw, field string) (*collections.ChangeResumeToken, error) {
	val := doc.Lookup(field)
	if val.IsZero() {
		return nil, nil
	}
	tokDoc, ok := val.DocumentOK()
	if !ok {
		return nil, fmt.Errorf("%s must be a document", field)
	}
	dataVal := tokDoc.Lookup("_data")
	if dataVal.IsZero() {
		return nil, collections.ErrChangeStreamInvalidToken
	}
	switch dataVal.Type {
	case bson.TypeString:
		tok, err := collections.ParseChangeResumeTokenHex(dataVal.StringValue())
		if err != nil {
			return nil, err
		}
		return &tok, nil
	case bson.TypeBinary:
		_, raw := dataVal.Binary()
		tok, err := collections.ParseChangeResumeTokenBytes(raw)
		if err != nil {
			return nil, err
		}
		return &tok, nil
	default:
		return nil, collections.ErrChangeStreamInvalidToken
	}
}

func parseChangeStreamOptions(stage wire.Document) (collections.WatchOptions, error) {
	val := bson.Raw(stage).Lookup("$changeStream")
	optsDoc, ok := val.DocumentOK()
	if !ok {
		return collections.WatchOptions{}, errors.New("$changeStream specification must be a document")
	}

	var opts collections.WatchOptions
	elems, err := optsDoc.Elements()
	if err != nil {
		return collections.WatchOptions{}, err
	}
	for _, elem := range elems {
		key, err := elem.KeyErr()
		if err != nil {
			return collections.WatchOptions{}, err
		}
		switch key {
		case "resumeAfter":
			tok, err := parseResumeTokenField(optsDoc, "resumeAfter")
			if err != nil {
				return collections.WatchOptions{}, err
			}
			opts.ResumeAfter = tok
		case "startAfter":
			tok, err := parseResumeTokenField(optsDoc, "startAfter")
			if err != nil {
				return collections.WatchOptions{}, err
			}
			opts.StartAfter = tok
		case "fullDocument":
			mode, ok := elem.Value().StringValueOK()
			if !ok {
				return collections.WatchOptions{}, errors.New("$changeStream.fullDocument must be a string")
			}
			if mode != "default" && mode != "updateLookup" {
				return collections.WatchOptions{}, fmt.Errorf("unsupported $changeStream.fullDocument mode %q", mode)
			}
			opts.FullDocument = mode
		case "fullDocumentBeforeChange":
			mode, ok := elem.Value().StringValueOK()
			if !ok || mode != "off" {
				return collections.WatchOptions{}, errors.New("$changeStream.fullDocumentBeforeChange only supports 'off'")
			}
		default:
			return collections.WatchOptions{}, fmt.Errorf("unsupported $changeStream option %q", key)
		}
	}
	if opts.ResumeAfter != nil && opts.StartAfter != nil {
		return collections.WatchOptions{}, errors.New("cannot specify both resumeAfter and startAfter")
	}
	return opts, nil
}

func parseMultiGroupChangeStreamOptions(stage wire.Document) (resumeAfter *CompositeResumeToken, fullDocument string, err error) {
	val := bson.Raw(stage).Lookup("$changeStream")
	optsDoc, ok := val.DocumentOK()
	if !ok {
		return nil, "", errors.New("$changeStream specification must be a document")
	}
	elems, err := optsDoc.Elements()
	if err != nil {
		return nil, "", err
	}
	var startAfter *CompositeResumeToken
	for _, elem := range elems {
		key, err := elem.KeyErr()
		if err != nil {
			return nil, "", err
		}
		switch key {
		case "resumeAfter":
			tok, err := parseCompositeResumeTokenField(optsDoc, "resumeAfter")
			if err != nil {
				return nil, "", err
			}
			resumeAfter = tok
		case "startAfter":
			tok, err := parseCompositeResumeTokenField(optsDoc, "startAfter")
			if err != nil {
				return nil, "", err
			}
			startAfter = tok
		case "fullDocument":
			mode, ok := elem.Value().StringValueOK()
			if !ok {
				return nil, "", errors.New("$changeStream.fullDocument must be a string")
			}
			if mode != "default" && mode != "updateLookup" {
				return nil, "", fmt.Errorf("unsupported $changeStream.fullDocument mode %q", mode)
			}
			fullDocument = mode
		case "fullDocumentBeforeChange":
			mode, ok := elem.Value().StringValueOK()
			if !ok || mode != "off" {
				return nil, "", errors.New("$changeStream.fullDocumentBeforeChange only supports 'off'")
			}
		default:
			return nil, "", fmt.Errorf("unsupported $changeStream option %q", key)
		}
	}
	if resumeAfter != nil && startAfter != nil {
		return nil, "", errors.New("cannot specify both resumeAfter and startAfter")
	}
	if resumeAfter == nil && startAfter != nil {
		resumeAfter = startAfter
	}
	return resumeAfter, fullDocument, nil
}

func compileChangeStreamDownstreamStages(pipeline []wire.Document) ([]mongoChangeStreamStage, error) {
	if len(pipeline) <= 1 {
		return nil, nil
	}
	stages := make([]mongoChangeStreamStage, 0, len(pipeline)-1)
	for i := 1; i < len(pipeline); i++ {
		elems, err := bson.Raw(pipeline[i]).Elements()
		if err != nil {
			return nil, err
		}
		if len(elems) != 1 {
			return nil, fmt.Errorf("change stream pipeline stage %d must have exactly one operator", i)
		}
		op, err := elems[0].KeyErr()
		if err != nil {
			return nil, err
		}
		specDoc, ok := elems[0].Value().DocumentOK()
		if !ok {
			return nil, fmt.Errorf("change stream stage %s requires a document", op)
		}
		switch op {
		case "$match":
			plan, err := parseFindPlan(nil, wire.Document(specDoc))
			if err != nil {
				return nil, fmt.Errorf("invalid $match stage in change stream: %w", err)
			}
			stages = append(stages, mongoChangeStreamStage{
				isMatch:   true,
				matchPlan: plan,
			})
		case "$project":
			proj, err := compileProjection(wire.Document(specDoc))
			if err != nil {
				return nil, fmt.Errorf("invalid $project stage in change stream: %w", err)
			}
			if proj.present && (!proj.includeID || (proj.mode == projectionExclude && changeStreamProjectionExcludesID(proj.fields))) {
				return nil, errors.New("change stream $project stage cannot exclude _id resume token")
			}
			stages = append(stages, mongoChangeStreamStage{
				isMatch: false,
				proj:    proj,
			})
		default:
			return nil, fmt.Errorf("unsupported change stream pipeline stage %q", op)
		}
	}
	return stages, nil
}

func changeStreamProjectionExcludesID(fields map[string]struct{}) bool {
	for field := range fields {
		if field == "_id" || strings.HasPrefix(field, "_id.") {
			return true
		}
	}
	return false
}

func formatInvalidateEventDocument(tok collections.ChangeResumeToken, clusterTime time.Time) (wire.Document, error) {
	return formatInvalidateEventDocumentWithToken(tok.EncodeHex(), tok.OpIndex, clusterTime)
}

func formatInvalidateEventDocumentWithToken(tokenHex string, opIndex uint32, clusterTime time.Time) (wire.Document, error) {
	tsSec := uint32(time.Now().Unix())
	if !clusterTime.IsZero() && clusterTime.Unix() > 0 {
		tsSec = uint32(clusterTime.Unix())
	}
	doc := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: tokenHex}}},
		{Key: "operationType", Value: "invalidate"},
		{Key: "clusterTime", Value: bson.Timestamp{T: tsSec, I: opIndex + 1}},
	}
	return marshalDocument(doc)
}

func decodeChangeEventDocumentKey(docID []byte) any {
	if len(docID) >= 2 && docID[0] == primaryKeyPrefixBSONValue {
		rv := bson.RawValue{Type: bson.Type(docID[1]), Value: docID[2:]}
		if rv.Validate() == nil {
			return rv
		}
	}
	return string(docID)
}

func encodeChangeEventDocumentBytes(mgr *collections.CollectionManager, collection string, format collections.DocumentFormat, payload []byte) (bson.Raw, bool) {
	if len(payload) == 0 {
		return nil, false
	}
	switch format {
	case collections.DocumentFormatBSON:
		if doc, err := storedDocumentToBSONWithFormat(nil, format, nil, payload); err == nil {
			raw := bson.Raw(doc)
			if raw.Validate() == nil {
				return raw, true
			}
		}
		return nil, false
	case collections.DocumentFormatDefault, collections.DocumentFormatJSON:
		if doc, err := storedDocumentToBSONWithFormat(nil, format, nil, payload); err == nil {
			return bson.Raw(doc), true
		}
		if format == collections.DocumentFormatDefault {
			if raw := bson.Raw(payload); raw.Validate() == nil {
				return raw, true
			}
		}
		return nil, false
	default:
		if mgr != nil && collection != "" {
			if col, err := mgr.OpenCollection(collection); err == nil {
				if decoder, err := newFindDocumentDecoder(col, format); err == nil {
					defer func() { _ = decoder.Close() }()
					if doc, err := decoder.decode(payload); err == nil {
						return bson.Raw(doc), true
					}
				}
			}
		}
		if doc, err := storedDocumentToBSONWithFormat(nil, collections.DocumentFormatJSON, nil, payload); err == nil {
			return bson.Raw(doc), true
		}
		return nil, false
	}
}

func encodeChangeEventFullDocument(mgr *collections.CollectionManager, ev collections.ChangeEvent) (bson.Raw, bool) {
	return encodeChangeEventDocumentBytes(mgr, ev.Collection, ev.DocumentFormat, ev.FullDocument)
}

func diffChangeEventDocuments(prefix string, priorRaw, updatedRaw bson.Raw, updatedFields *bson.D, removed *[]string) {
	priorElems, priorErr := priorRaw.Elements()
	updatedElems, updatedErr := updatedRaw.Elements()
	if priorErr != nil || updatedErr != nil {
		return
	}
	priorByKey := make(map[string]bson.RawValue, len(priorElems))
	for _, elem := range priorElems {
		key, err := elem.KeyErr()
		if err != nil {
			continue
		}
		val, err := elem.ValueErr()
		if err != nil {
			continue
		}
		priorByKey[key] = val
	}
	updatedKeys := make(map[string]struct{}, len(updatedElems))
	for _, elem := range updatedElems {
		key, err := elem.KeyErr()
		if err != nil {
			continue
		}
		val, err := elem.ValueErr()
		if err != nil {
			continue
		}
		updatedKeys[key] = struct{}{}
		path := key
		if prefix != "" {
			path = prefix + "." + key
		}
		prev, existed := priorByKey[key]
		if !existed {
			*updatedFields = append(*updatedFields, bson.E{Key: path, Value: val})
			continue
		}
		if prev.Type == val.Type && bytes.Equal(prev.Value, val.Value) {
			continue
		}
		if prev.Type == bson.TypeEmbeddedDocument && val.Type == bson.TypeEmbeddedDocument {
			diffChangeEventDocuments(path, bson.Raw(prev.Value), bson.Raw(val.Value), updatedFields, removed)
			continue
		}
		*updatedFields = append(*updatedFields, bson.E{Key: path, Value: val})
	}
	for key := range priorByKey {
		if _, ok := updatedKeys[key]; !ok {
			path := key
			if prefix != "" {
				path = prefix + "." + key
			}
			*removed = append(*removed, path)
		}
	}
}

func buildChangeEventUpdateDescription(mgr *collections.CollectionManager, ev collections.ChangeEvent) bson.D {
	updatedFields := bson.D{}
	removedFields := bson.A{}
	truncatedArrays := bson.A{}

	updatedPayload := ev.UpdatedDocument
	if len(updatedPayload) == 0 {
		updatedPayload = ev.FullDocument
	}
	snapFormat := ev.SnapshotDocumentFormat
	if snapFormat == "" {
		snapFormat = ev.DocumentFormat
	}
	priorRaw, priorOK := encodeChangeEventDocumentBytes(mgr, ev.Collection, snapFormat, ev.PriorDocument)
	updatedRaw, updatedOK := encodeChangeEventDocumentBytes(mgr, ev.Collection, snapFormat, updatedPayload)
	if priorOK && updatedOK {
		var removed []string
		diffChangeEventDocuments("", priorRaw, updatedRaw, &updatedFields, &removed)
		sort.Strings(removed)
		for _, path := range removed {
			removedFields = append(removedFields, path)
		}
	}
	return bson.D{
		{Key: "updatedFields", Value: updatedFields},
		{Key: "removedFields", Value: removedFields},
		{Key: "truncatedArrays", Value: truncatedArrays},
	}
}

func formatChangeEventDocument(mgr *collections.CollectionManager, ev collections.ChangeEvent) (wire.Document, error) {
	return formatChangeEventDocumentWithTokenOpts(mgr, ev, ev.Token.EncodeHex(), false)
}

func formatChangeEventDocumentWithToken(mgr *collections.CollectionManager, ev collections.ChangeEvent, tokenHex string) (wire.Document, error) {
	return formatChangeEventDocumentWithTokenOpts(mgr, ev, tokenHex, false)
}

func formatMultiGroupChangeEventDocumentWithToken(mgr *collections.CollectionManager, ev collections.ChangeEvent, tokenHex string) (wire.Document, error) {
	return formatChangeEventDocumentWithTokenOpts(mgr, ev, tokenHex, true)
}

func formatChangeEventDocumentWithTokenOpts(mgr *collections.CollectionManager, ev collections.ChangeEvent, tokenHex string, requireFullDocumentDecode bool) (wire.Document, error) {
	if ev.OperationType == collections.ChangeOpInvalidate {
		return formatInvalidateEventDocumentWithToken(tokenHex, ev.Token.OpIndex, ev.ClusterTime)
	}
	nsDB, nsColl := ev.Collection, ""
	if idx := strings.IndexByte(ev.Collection, '.'); idx >= 0 {
		nsDB = ev.Collection[:idx]
		nsColl = ev.Collection[idx+1:]
	}
	tsSec := uint32(0)
	if !ev.ClusterTime.IsZero() && ev.ClusterTime.Unix() > 0 {
		tsSec = uint32(ev.ClusterTime.Unix())
	}
	nsDoc := bson.D{{Key: "db", Value: nsDB}}
	if ev.OperationType != collections.ChangeOpDropDatabase {
		nsDoc = append(nsDoc, bson.E{Key: "coll", Value: nsColl})
	}
	doc := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: tokenHex}}},
		{Key: "operationType", Value: string(ev.OperationType)},
		{Key: "clusterTime", Value: bson.Timestamp{T: tsSec, I: ev.Token.OpIndex + 1}},
		{Key: "ns", Value: nsDoc},
	}
	if ev.OperationType != collections.ChangeOpDrop && ev.OperationType != collections.ChangeOpDropDatabase && ev.OperationType != collections.ChangeOpRename && len(ev.DocumentID) > 0 {
		doc = append(doc, bson.E{
			Key:   "documentKey",
			Value: bson.D{{Key: "_id", Value: decodeChangeEventDocumentKey(ev.DocumentID)}},
		})
	}
	if ev.OperationType == collections.ChangeOpRename && ev.ToCollection != "" {
		toDB, toColl := ev.ToCollection, ""
		if idx := strings.IndexByte(ev.ToCollection, '.'); idx >= 0 {
			toDB = ev.ToCollection[:idx]
			toColl = ev.ToCollection[idx+1:]
		}
		doc = append(doc, bson.E{
			Key:   "to",
			Value: bson.D{{Key: "db", Value: toDB}, {Key: "coll", Value: toColl}},
		})
	}
	if ev.OperationType == collections.ChangeOpUpdate {
		doc = append(doc, bson.E{
			Key:   "updateDescription",
			Value: buildChangeEventUpdateDescription(mgr, ev),
		})
	}
	if ev.FullDocumentNull {
		doc = append(doc, bson.E{Key: "fullDocument", Value: nil})
	} else if len(ev.FullDocument) > 0 {
		fullRaw, ok := encodeChangeEventFullDocument(mgr, ev)
		if !ok {
			if requireFullDocumentDecode {
				return nil, fmt.Errorf("cannot decode multi-group change event fullDocument for collection %q (format=%q): remote shard sources must emit materialized BSON or JSON payloads", ev.Collection, ev.DocumentFormat)
			}
		} else {
			doc = append(doc, bson.E{Key: "fullDocument", Value: fullRaw})
		}
	}
	return marshalDocument(doc)
}

func applyChangeStreamStages(evDoc wire.Document, stages []mongoChangeStreamStage) (wire.Document, bool, error) {
	cur := evDoc
	for i := range stages {
		st := &stages[i]
		if st.isMatch {
			ok, err := documentMatchesPlan(cur, st.matchPlan)
			if err != nil {
				return nil, false, err
			}
			if !ok {
				return nil, false, nil
			}
		} else {
			projected, err := projectDocumentWithProjection(cur, st.proj)
			if err != nil {
				return nil, false, err
			}
			cur = projected
		}
	}
	return cur, true, nil
}

func marshalChangeStreamCursorResponse(ns string, cursorID int64, batchKey string, batch []wire.Document, postToken collections.ChangeResumeToken) (wire.Document, error) {
	return marshalChangeStreamCursorResponseWithToken(ns, cursorID, batchKey, batch, postToken.EncodeHex())
}

func marshalChangeStreamCursorResponseWithToken(ns string, cursorID int64, batchKey string, batch []wire.Document, postTokenHex string) (wire.Document, error) {
	arr := make(bson.A, len(batch))
	for i, d := range batch {
		arr[i] = bson.Raw(d)
	}
	cursorDoc := bson.D{
		{Key: batchKey, Value: arr},
		{Key: "id", Value: cursorID},
		{Key: "ns", Value: ns},
		{Key: "postBatchResumeToken", Value: bson.D{{Key: "_data", Value: postTokenHex}}},
	}
	return marshalDocument(bson.D{
		{Key: "cursor", Value: cursorDoc},
		{Key: "ok", Value: 1.0},
	})
}

func (s *Server) changeStreamAggregateResponse(ctx context.Context, command wire.Document, pipeline []wire.Document, cursorOwner int64) (wire.Document, error) {
	var (
		useMultiGroup      bool
		multiGroupProvider ClusterMultiGroupChangeStreamProvider
		singleOwnerStatus  ClusterSingleOwnerStatus
		singleSupported    bool
	)
	if s.clusterSubmitterConfigured() {
		singleOwnerStatus, singleSupported, _ = s.clusterSingleOwnerStatus(ctx)
		if mp, ok := s.ClusterSubmitter.(ClusterMultiGroupChangeStreamProvider); ok && !singleSupported {
			useMultiGroup = true
			multiGroupProvider = mp
		} else if !singleSupported {
			return commandError(commandCodeBadValue, "BadValue", "Mongo gateway $changeStream is disabled in cluster mode")
		}
	}

	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}

	cursorDoc, err := requiredDocumentField(command, "cursor")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if err := validateAggregateCursor(cursorDoc); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	batchSizeRaw, batchSizeSet, err := optionalInt32FieldWithPresence(cursorDoc, "batchSize")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	batchSize, err := normalizeBatchSize(int(batchSizeRaw), batchSizeSet, defaultCursorBatchSize)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	explicitZeroBatchSize := batchSizeSet && batchSize == 0

	dbWide := isAggregateDatabaseTarget(command)
	var (
		ns         string
		collection string
	)
	if dbWide {
		ns = db + ".$cmd.aggregate"
	} else {
		collection, err = commandString(command, "aggregate")
		if err != nil {
			return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
		}
		ns = db + "." + collection
	}

	if !useMultiGroup && s.clusterSubmitterConfigured() {
		if mp, ok := s.ClusterSubmitter.(ClusterMultiGroupChangeStreamProvider); ok && dbWide {
			dbOwned := singleOwnerStatus.DatabaseWideOwned
			if singleOwnerStatus.OwnsDatabase != nil {
				dbOwned = singleOwnerStatus.OwnsDatabase(db)
			}
			if !dbOwned {
				useMultiGroup = true
				multiGroupProvider = mp
			}
		}
	}

	if useMultiGroup {
		return s.multiGroupChangeStreamAggregateResponse(ctx, multiGroupProvider, db, collection, ns, dbWide, pipeline, batchSize, explicitZeroBatchSize, cursorOwner)
	}

	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}

	watchOpts, err := parseChangeStreamOptions(pipeline[0])
	if err != nil {
		if errors.Is(err, collections.ErrChangeStreamInvalidToken) {
			return commandError(commandCodeInvalidResumeToken, "InvalidResumeToken", err.Error())
		}
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if dbWide {
		watchOpts.CollectionPrefix = db + "."
	} else {
		watchOpts.Collection = db + "." + collection
	}
	if _, errDoc, err, ok := s.authorizeClusterChangeStream(ctx, db, collection, dbWide); !ok {
		return errDoc, err
	}

	stages, err := compileChangeStreamDownstreamStages(pipeline)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}

	if ctx != nil && ctx.Err() != nil {
		return readCommandError(ctx, ctx.Err())
	}
	stream, err := s.Collections.Watch(ctx, watchOpts)
	if err != nil {
		if errors.Is(err, collections.ErrChangeStreamHistoryLost) {
			return commandError(commandCodeChangeStreamHistoryLost, "ChangeStreamHistoryLost", err.Error())
		}
		if errors.Is(err, collections.ErrChangeStreamInvalidToken) {
			return commandError(commandCodeInvalidResumeToken, "InvalidResumeToken", err.Error())
		}
		return readCommandError(ctx, err)
	}

	csCursor := &mongoChangeStreamCursor{
		collections:    s.Collections,
		stream:         stream,
		stages:         stages,
		dbWide:         dbWide,
		dbName:         db,
		collectionName: collection,
		lastToken:      stream.ResumeToken(),
	}

	var firstBatch []wire.Document
	postToken := csCursor.lastToken
	invalidated := false
	if !explicitZeroBatchSize {
		// Drain any immediately available replay events into firstBatch.
		csCursor.mu.Lock()
		firstBatch, postToken, err = csCursor.drainImmediateIntoLocked(nil, 0, batchSize, s.maxChangeStreamBatchBytes())
		if err == nil && len(firstBatch) == 0 && !csCursor.hasPendingEvent && !csCursor.invalidated {
			if scanned := csCursor.stream.LatestScannedToken(); scanned.Compare(csCursor.lastToken) > 0 {
				csCursor.lastToken = scanned
				postToken = scanned
			}
		}
		invalidated = csCursor.invalidated
		csCursor.mu.Unlock()
		if err != nil {
			csCursor.close()
			if errors.Is(err, collections.ErrChangeStreamHistoryLost) {
				return commandError(commandCodeChangeStreamHistoryLost, "ChangeStreamHistoryLost", err.Error())
			}
			if errors.Is(err, errChangeStreamEventTooLarge) {
				return commandError(commandCodeBSONObjectTooLarge, "BSONObjectTooLarge", err.Error())
			}
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
	}

	if invalidated {
		csCursor.close()
		return marshalChangeStreamCursorResponse(ns, 0, "firstBatch", firstBatch, postToken)
	}

	var principal AuthUser
	if user := s.authUser(cursorOwner); user != nil {
		principal = *user
	}

	s.cursorMu.Lock()
	if s.closed.Load() {
		s.cursorMu.Unlock()
		csCursor.close()
		return commandError(commandCodeShutdownInProgress, "ShutdownInProgress", errServerClosed.Error())
	}
	s.reapExpiredCursorsLocked(time.Now())
	if s.maxOpenCursors() > 0 && len(s.cursors) >= s.maxOpenCursors() {
		s.cursorMu.Unlock()
		csCursor.close()
		return commandError(commandCodeBadValue, "BadValue", "maximum number of open cursors reached")
	}
	cursorID := s.nextCursorID.Add(1)
	s.addCursorLocked(cursorID, &serverCursor{
		ns:           ns,
		owner:        cursorOwner,
		principal:    principal,
		changeStream: csCursor,
		lastUsed:     time.Now(),
	})
	s.cursorMu.Unlock()

	return marshalChangeStreamCursorResponse(ns, cursorID, "firstBatch", firstBatch, postToken)
}

func (s *Server) multiGroupChangeStreamAggregateResponse(
	ctx context.Context,
	provider ClusterMultiGroupChangeStreamProvider,
	db, collection, ns string,
	dbWide bool,
	pipeline []wire.Document,
	batchSize int,
	explicitZeroBatchSize bool,
	cursorOwner int64,
) (wire.Document, error) {
	resumeAfter, fullDocument, err := parseMultiGroupChangeStreamOptions(pipeline[0])
	if err != nil {
		if errors.Is(err, collections.ErrChangeStreamInvalidToken) {
			return commandError(commandCodeInvalidResumeToken, "InvalidResumeToken", err.Error())
		}
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	stages, err := compileChangeStreamDownstreamStages(pipeline)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if ctx != nil && ctx.Err() != nil {
		return readCommandError(ctx, ctx.Err())
	}
	mgStream, err := openMultiGroupChangeStream(ctx, provider, db, collection, resumeAfter, fullDocument)
	if err != nil {
		if errors.Is(err, collections.ErrChangeStreamHistoryLost) {
			return commandError(commandCodeChangeStreamHistoryLost, "ChangeStreamHistoryLost", err.Error())
		}
		if errors.Is(err, collections.ErrChangeStreamInvalidToken) {
			return commandError(commandCodeInvalidResumeToken, "InvalidResumeToken", err.Error())
		}
		return readCommandError(ctx, err)
	}

	csCursor := &mongoChangeStreamCursor{
		collections:        s.Collections,
		multiGroup:         mgStream,
		stages:             stages,
		dbWide:             dbWide,
		dbName:             db,
		collectionName:     collection,
		lastCompositeToken: mgStream.ResumeToken(),
	}

	var firstBatch []wire.Document
	postToken := csCursor.lastCompositeToken.Clone()
	invalidated := false
	if !explicitZeroBatchSize {
		csCursor.mu.Lock()
		firstBatch, postToken, err = csCursor.drainMultiGroupImmediateIntoLocked(ctx, nil, 0, batchSize, s.maxChangeStreamBatchBytes())
		if err == nil && len(firstBatch) == 0 && !csCursor.hasPendingEvent && !csCursor.invalidated {
			scanned := csCursor.multiGroup.LatestScannedCompositeToken()
			csCursor.lastCompositeToken = scanned
			postToken = scanned
		}
		invalidated = csCursor.invalidated
		csCursor.mu.Unlock()
		if err != nil {
			csCursor.close()
			if errors.Is(err, collections.ErrChangeStreamHistoryLost) {
				return commandError(commandCodeChangeStreamHistoryLost, "ChangeStreamHistoryLost", err.Error())
			}
			if errors.Is(err, errChangeStreamEventTooLarge) {
				return commandError(commandCodeBSONObjectTooLarge, "BSONObjectTooLarge", err.Error())
			}
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
	}

	if invalidated {
		csCursor.close()
		return marshalChangeStreamCursorResponseWithToken(ns, 0, "firstBatch", firstBatch, postToken.EncodeHex())
	}

	var principal AuthUser
	if user := s.authUser(cursorOwner); user != nil {
		principal = *user
	}

	s.cursorMu.Lock()
	if s.closed.Load() {
		s.cursorMu.Unlock()
		csCursor.close()
		return commandError(commandCodeShutdownInProgress, "ShutdownInProgress", errServerClosed.Error())
	}
	s.reapExpiredCursorsLocked(time.Now())
	if s.maxOpenCursors() > 0 && len(s.cursors) >= s.maxOpenCursors() {
		s.cursorMu.Unlock()
		csCursor.close()
		return commandError(commandCodeBadValue, "BadValue", "maximum number of open cursors reached")
	}
	cursorID := s.nextCursorID.Add(1)
	s.addCursorLocked(cursorID, &serverCursor{
		ns:           ns,
		owner:        cursorOwner,
		principal:    principal,
		changeStream: csCursor,
		lastUsed:     time.Now(),
	})
	s.cursorMu.Unlock()

	return marshalChangeStreamCursorResponseWithToken(ns, cursorID, "firstBatch", firstBatch, postToken.EncodeHex())
}

func (c *mongoChangeStreamCursor) drainMultiGroupImmediateIntoLocked(ctx context.Context, batch []wire.Document, batchBytes int, limit, maxBatchBytes int) ([]wire.Document, CompositeResumeToken, error) {
	for !c.invalidated && (limit <= 0 || len(batch) < limit) {
		var (
			ev   collections.ChangeEvent
			ctok CompositeResumeToken
			ok   bool
			err  error
		)
		if c.hasPendingEvent {
			ev = c.pendingEvent
			ctok = c.pendingCompositeToken
			c.pendingEvent = collections.ChangeEvent{}
			c.pendingCompositeToken = CompositeResumeToken{}
			c.hasPendingEvent = false
			ok = true
		} else {
			ev, ctok, ok, err = c.multiGroup.TryNext(ctx)
			if err != nil {
				if len(batch) > 0 {
					break
				}
				return nil, c.lastCompositeToken.Clone(), err
			}
			if !ok {
				break
			}
		}

		doc, err := formatMultiGroupChangeEventDocumentWithToken(c.collections, ev, ctok.EncodeHex())
		if err != nil {
			c.pendingEvent = ev
			c.pendingCompositeToken = ctok
			c.hasPendingEvent = true
			if len(batch) > 0 {
				break
			}
			return nil, c.lastCompositeToken.Clone(), err
		}
		filtered, keep, err := applyChangeStreamStages(doc, c.stages)
		if err != nil {
			if len(batch) > 0 {
				c.pendingEvent = ev
				c.pendingCompositeToken = ctok
				c.hasPendingEvent = true
				break
			}
			return nil, c.lastCompositeToken.Clone(), err
		}
		isInvalidate := ev.OperationType == collections.ChangeOpInvalidate
		if !keep {
			c.lastCompositeToken = ctok
			if isInvalidate {
				c.invalidated = true
				if c.multiGroup != nil {
					_ = c.multiGroup.Close()
				}
				break
			}
			continue
		}
		docBytes := findBatchDocumentBytes(filtered, len(batch))
		if findBatchOverheadBytes+docBytes > maxBatchBytes {
			c.pendingEvent = ev
			c.pendingCompositeToken = ctok
			c.hasPendingEvent = true
			if len(batch) > 0 {
				break
			}
			return nil, c.lastCompositeToken.Clone(), errChangeStreamEventTooLarge
		}
		if len(batch) > 0 && findBatchOverheadBytes+batchBytes+docBytes > maxBatchBytes {
			c.pendingEvent = ev
			c.pendingCompositeToken = ctok
			c.hasPendingEvent = true
			break
		}
		c.lastCompositeToken = ctok
		batch = append(batch, filtered)
		batchBytes += docBytes
		if isInvalidate {
			c.invalidated = true
			if c.multiGroup != nil {
				_ = c.multiGroup.Close()
			}
			break
		}
	}
	return batch, c.lastCompositeToken.Clone(), nil
}

func (c *mongoChangeStreamCursor) drainImmediate(limit, maxBatchBytes int) ([]wire.Document, collections.ChangeResumeToken, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.drainImmediateIntoLocked(nil, 0, limit, maxBatchBytes)
}

func (c *mongoChangeStreamCursor) drainImmediateIntoLocked(batch []wire.Document, batchBytes int, limit, maxBatchBytes int) ([]wire.Document, collections.ChangeResumeToken, error) {
	for !c.invalidated && (limit <= 0 || len(batch) < limit) {
		var (
			ev  collections.ChangeEvent
			ok  bool
			err error
		)
		if c.hasPendingEvent {
			ev = c.pendingEvent
			c.pendingEvent = collections.ChangeEvent{}
			c.hasPendingEvent = false
			ok = true
		} else {
			ev, ok, err = c.stream.TryNext()
			if err != nil {
				return nil, c.lastToken, err
			}
			if !ok {
				break
			}
		}

		doc, err := formatChangeEventDocument(c.collections, ev)
		if err != nil {
			if len(batch) > 0 {
				c.pendingEvent = ev
				c.hasPendingEvent = true
				break
			}
			return nil, c.lastToken, err
		}
		filtered, keep, err := applyChangeStreamStages(doc, c.stages)
		if err != nil {
			if len(batch) > 0 {
				c.pendingEvent = ev
				c.hasPendingEvent = true
				break
			}
			return nil, c.lastToken, err
		}
		isInvalidate := ev.OperationType == collections.ChangeOpInvalidate
		if !keep {
			c.lastToken = ev.Token
			if isInvalidate {
				c.invalidated = true
				if c.stream != nil {
					_ = c.stream.Close()
				}
				break
			}
			continue
		}
		docBytes := findBatchDocumentBytes(filtered, len(batch))
		if findBatchOverheadBytes+docBytes > maxBatchBytes {
			c.pendingEvent = ev
			c.hasPendingEvent = true
			if len(batch) > 0 {
				break
			}
			return nil, c.lastToken, errChangeStreamEventTooLarge
		}
		if len(batch) > 0 && findBatchOverheadBytes+batchBytes+docBytes > maxBatchBytes {
			c.pendingEvent = ev
			c.hasPendingEvent = true
			break
		}
		c.lastToken = ev.Token
		batch = append(batch, filtered)
		batchBytes += docBytes
		if isInvalidate {
			c.invalidated = true
			if c.stream != nil {
				_ = c.stream.Close()
			}
			break
		}
	}
	return batch, c.lastToken, nil
}

func (s *Server) lookupChangeStreamCursor(cursorID int64, ns string, owner int64) (*mongoChangeStreamCursor, bool) {
	s.cursorMu.Lock()
	defer s.cursorMu.Unlock()
	s.reapExpiredCursorsLocked(time.Now())
	cursor := s.cursors[cursorID]
	if cursor == nil || cursor.changeStream == nil {
		return nil, false
	}
	if cursor.ns != ns || cursor.owner != owner || !cursorPrincipalMatches(cursor, s.authUser(owner)) {
		return nil, false
	}
	cursor.lastUsed = time.Now()
	return cursor.changeStream, true
}

func (s *Server) touchChangeStreamCursor(cursorID int64) {
	s.cursorMu.Lock()
	if cur := s.cursors[cursorID]; cur != nil {
		cur.lastUsed = time.Now()
	}
	s.cursorMu.Unlock()
}

func (s *Server) changeStreamCommandErrorAndCleanup(cursorID int64, err error) (wire.Document, bool, error) {
	if errors.Is(err, collections.ErrChangeStreamHistoryLost) || errors.Is(err, collections.ErrChangeStreamClosed) {
		s.cursorMu.Lock()
		s.deleteCursorLocked(cursorID)
		s.cursorMu.Unlock()
	}
	return changeStreamCommandError(cursorID, err)
}

func changeStreamCommandError(cursorID int64, err error) (wire.Document, bool, error) {
	if errors.Is(err, collections.ErrChangeStreamHistoryLost) {
		doc, err2 := commandError(commandCodeChangeStreamHistoryLost, "ChangeStreamHistoryLost", err.Error())
		return doc, true, err2
	}
	if errors.Is(err, collections.ErrChangeStreamClosed) {
		doc, err2 := commandError(commandCodeCursorNotFound, "CursorNotFound", fmt.Sprintf("cursor closed: %d", cursorID))
		return doc, true, err2
	}
	if errors.Is(err, errChangeStreamEventTooLarge) {
		doc, err2 := commandError(commandCodeBSONObjectTooLarge, "BSONObjectTooLarge", err.Error())
		return doc, true, err2
	}
	doc, err2 := commandError(commandCodeBadValue, "BadValue", err.Error())
	return doc, true, err2
}

const defaultChangeStreamGetMoreAwait = 1000 * time.Millisecond

func (s *Server) changeStreamGetMoreResponse(ctx context.Context, cursorID int64, ns string, owner int64, batchSize int, maxTimeMS int64, maxTimeSet bool) (wire.Document, bool, error) {
	csCursor, ok := s.lookupChangeStreamCursor(cursorID, ns, owner)
	if !ok {
		return nil, false, nil
	}
	defer s.touchChangeStreamCursor(cursorID)
	if csCursor.dbWide && !s.authorizedResource(owner, csCursor.dbName, "", authorizationRead) {
		s.authorizationDenied.Add(1)
		doc, err := commandError(13, "Unauthorized", "not authorized for command getMore")
		return doc, true, err
	}

	limit := batchSize
	if limit <= 0 {
		limit = defaultCursorBatchSize
	}

	csCursor.mu.Lock()
	csLocked := true
	defer func() {
		if csLocked {
			csCursor.mu.Unlock()
		}
	}()

	if csCursor.closed.Load() {
		doc, err := commandError(commandCodeCursorNotFound, "CursorNotFound", fmt.Sprintf("cursor not found: %d", cursorID))
		return doc, true, err
	}
	if csCursor.multiGroup != nil {
		maxBatchBytes := s.maxChangeStreamBatchBytes()
		batch, postToken, err := csCursor.drainMultiGroupImmediateIntoLocked(ctx, nil, 0, limit, maxBatchBytes)
		if err != nil {
			return s.changeStreamCommandErrorAndCleanup(cursorID, err)
		}
		var awaitDuration time.Duration
		if !maxTimeSet {
			awaitDuration = defaultChangeStreamGetMoreAwait
		} else if maxTimeMS > 0 {
			awaitDuration = time.Duration(maxTimeMS) * time.Millisecond
		}
		if len(batch) == 0 && !csCursor.invalidated && awaitDuration > 0 {
			if ctx == nil {
				ctx = context.Background()
			}
			waitCtx, cancel := context.WithTimeout(ctx, awaitDuration)
			defer cancel()
			for len(batch) == 0 && !csCursor.invalidated {
				if waitCtx.Err() != nil {
					break
				}
				ev, ctok, nextErr := csCursor.multiGroup.Next(waitCtx)
				if nextErr != nil {
					if errors.Is(nextErr, context.DeadlineExceeded) {
						break
					}
					if errors.Is(nextErr, context.Canceled) {
						if ctx.Err() != nil {
							doc, err2 := commandError(commandCodeShutdownInProgress, "Interrupted", ctx.Err().Error())
							return doc, true, err2
						}
						break
					}
					return s.changeStreamCommandErrorAndCleanup(cursorID, nextErr)
				}
				doc, fmtErr := formatMultiGroupChangeEventDocumentWithToken(s.Collections, ev, ctok.EncodeHex())
				if fmtErr != nil {
					csCursor.pendingEvent = ev
					csCursor.pendingCompositeToken = ctok
					csCursor.hasPendingEvent = true
					errDoc, err2 := commandError(commandCodeBadValue, "BadValue", fmtErr.Error())
					return errDoc, true, err2
				}
				filtered, keep, stErr := applyChangeStreamStages(doc, csCursor.stages)
				if stErr != nil {
					errDoc, err2 := commandError(commandCodeBadValue, "BadValue", stErr.Error())
					return errDoc, true, err2
				}
				isInvalidate := ev.OperationType == collections.ChangeOpInvalidate
				if !keep {
					csCursor.lastCompositeToken = ctok
					postToken = ctok
					if isInvalidate {
						csCursor.invalidated = true
						_ = csCursor.multiGroup.Close()
						break
					}
					continue
				}
				docBytes := findBatchDocumentBytes(filtered, 0)
				if findBatchOverheadBytes+docBytes > maxBatchBytes {
					csCursor.pendingEvent = ev
					csCursor.pendingCompositeToken = ctok
					csCursor.hasPendingEvent = true
					return changeStreamCommandError(cursorID, errChangeStreamEventTooLarge)
				}
				csCursor.lastCompositeToken = ctok
				postToken = ctok
				batch = append(batch, filtered)
				if isInvalidate {
					csCursor.invalidated = true
					_ = csCursor.multiGroup.Close()
					break
				}
				if !csCursor.invalidated && (limit <= 0 || len(batch) < limit) {
					var extraErr error
					batch, postToken, extraErr = csCursor.drainMultiGroupImmediateIntoLocked(ctx, batch, docBytes, limit, maxBatchBytes)
					if extraErr != nil {
						return changeStreamCommandError(cursorID, extraErr)
					}
				}
				break
			}
		}
		if len(batch) == 0 && !csCursor.hasPendingEvent && !csCursor.invalidated {
			scanned := csCursor.multiGroup.LatestScannedCompositeToken()
			csCursor.lastCompositeToken = scanned
			postToken = scanned
		}
		invalidated := csCursor.invalidated
		csCursor.mu.Unlock()
		csLocked = false

		responseCursorID := cursorID
		if invalidated {
			responseCursorID = 0
			s.cursorMu.Lock()
			s.deleteCursorLocked(cursorID)
			s.cursorMu.Unlock()
			csCursor.close()
		} else {
			s.cursorMu.Lock()
			if cur := s.cursors[cursorID]; cur != nil {
				cur.lastUsed = time.Now()
			}
			s.cursorMu.Unlock()
		}
		doc, err := marshalChangeStreamCursorResponseWithToken(ns, responseCursorID, "nextBatch", batch, postToken.EncodeHex())
		return doc, true, err
	}
	if s.clusterSubmitterConfigured() {
		if _, errDoc, err, ok := s.authorizeClusterChangeStream(ctx, csCursor.dbName, csCursor.collectionName, csCursor.dbWide); !ok {
			csCursor.close()
			s.cursorMu.Lock()
			s.deleteCursorLocked(cursorID)
			s.cursorMu.Unlock()
			return errDoc, true, err
		}
	}

	maxBatchBytes := s.maxChangeStreamBatchBytes()
	batch, postToken, err := csCursor.drainImmediateIntoLocked(nil, 0, limit, maxBatchBytes)
	if err != nil {
		return s.changeStreamCommandErrorAndCleanup(cursorID, err)
	}

	var awaitDuration time.Duration
	if !maxTimeSet {
		awaitDuration = defaultChangeStreamGetMoreAwait
	} else if maxTimeMS > 0 {
		awaitDuration = time.Duration(maxTimeMS) * time.Millisecond
	}
	if len(batch) == 0 && !csCursor.invalidated && awaitDuration > 0 {
		if ctx == nil {
			ctx = context.Background()
		}
		waitCtx, cancel := context.WithTimeout(ctx, awaitDuration)
		defer cancel()

		for len(batch) == 0 && !csCursor.invalidated {
			if waitCtx.Err() != nil {
				break
			}
			ev, nextErr := csCursor.stream.Next(waitCtx)
			if nextErr != nil {
				if errors.Is(nextErr, context.DeadlineExceeded) {
					break
				}
				if errors.Is(nextErr, context.Canceled) {
					if ctx.Err() != nil {
						doc, err2 := commandError(commandCodeShutdownInProgress, "Interrupted", ctx.Err().Error())
						return doc, true, err2
					}
					break
				}
				return s.changeStreamCommandErrorAndCleanup(cursorID, nextErr)
			}
			doc, fmtErr := formatChangeEventDocument(s.Collections, ev)
			if fmtErr != nil {
				errDoc, err2 := commandError(commandCodeBadValue, "BadValue", fmtErr.Error())
				return errDoc, true, err2
			}
			filtered, keep, stErr := applyChangeStreamStages(doc, csCursor.stages)
			if stErr != nil {
				errDoc, err2 := commandError(commandCodeBadValue, "BadValue", stErr.Error())
				return errDoc, true, err2
			}
			isInvalidate := ev.OperationType == collections.ChangeOpInvalidate
			if !keep {
				csCursor.lastToken = ev.Token
				postToken = ev.Token
				if isInvalidate {
					csCursor.invalidated = true
					if csCursor.stream != nil {
						_ = csCursor.stream.Close()
					}
					break
				}
				continue
			}
			docBytes := findBatchDocumentBytes(filtered, 0)
			if findBatchOverheadBytes+docBytes > maxBatchBytes {
				csCursor.pendingEvent = ev
				csCursor.hasPendingEvent = true
				return changeStreamCommandError(cursorID, errChangeStreamEventTooLarge)
			}
			csCursor.lastToken = ev.Token
			postToken = ev.Token
			batch = append(batch, filtered)
			if isInvalidate {
				csCursor.invalidated = true
				if csCursor.stream != nil {
					_ = csCursor.stream.Close()
				}
				break
			}
			// Drain any additional immediately queued events (including invalidate) up to limit and byte budget.
			if !csCursor.invalidated && (limit <= 0 || len(batch) < limit) {
				var extraErr error
				batch, postToken, extraErr = csCursor.drainImmediateIntoLocked(batch, docBytes, limit, maxBatchBytes)
				if extraErr != nil {
					return changeStreamCommandError(cursorID, extraErr)
				}
			}
			break
		}
	}

	if len(batch) == 0 && !csCursor.hasPendingEvent && !csCursor.invalidated {
		if s.clusterSubmitterConfigured() {
			if _, errDoc, err, ok := s.authorizeClusterChangeStream(ctx, csCursor.dbName, csCursor.collectionName, csCursor.dbWide); !ok {
				csCursor.close()
				s.cursorMu.Lock()
				s.deleteCursorLocked(cursorID)
				s.cursorMu.Unlock()
				return errDoc, true, err
			}
		}
		if scanned := csCursor.stream.LatestScannedToken(); scanned.Compare(csCursor.lastToken) > 0 {
			csCursor.lastToken = scanned
			postToken = scanned
		}
	}
	invalidated := csCursor.invalidated

	csCursor.mu.Unlock()
	csLocked = false

	responseCursorID := cursorID
	if invalidated {
		responseCursorID = 0
		s.cursorMu.Lock()
		s.deleteCursorLocked(cursorID)
		s.cursorMu.Unlock()
		csCursor.close()
	} else {
		s.cursorMu.Lock()
		if cur := s.cursors[cursorID]; cur != nil {
			cur.lastUsed = time.Now()
		}
		s.cursorMu.Unlock()
	}

	doc, err := marshalChangeStreamCursorResponse(ns, responseCursorID, "nextBatch", batch, postToken)
	return doc, true, err
}

func optionalInt64Field(doc wire.Document, key string) (int64, bool, error) {
	val := bson.Raw(doc).Lookup(key)
	if val.IsZero() {
		return 0, false, nil
	}
	switch val.Type {
	case bson.TypeInt32:
		return int64(val.Int32()), true, nil
	case bson.TypeInt64:
		return val.Int64(), true, nil
	case bson.TypeDouble:
		d := val.Double()
		if d < 0 || d != float64(int64(d)) {
			return 0, false, fmt.Errorf("%s must be a non-negative integer", key)
		}
		return int64(d), true, nil
	default:
		return 0, false, fmt.Errorf("%s must be an integer", key)
	}
}
