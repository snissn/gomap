package mongogateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const (
	fastPrimaryFindDocBufInitCap = 1024
	fastPrimaryFindDocBufMaxCap  = 64 * 1024
)

var fastPrimaryFindDocBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, fastPrimaryFindDocBufInitCap)
		return &buf
	},
}

type fastPrimaryFindRequest struct {
	collection string
	database   string
	idValue    bson.RawValue
}

type fastEqualityFindRequest struct {
	collection string
	database   string
	field      string
	value      bson.RawValue
	limit      int64
	hasLimit   bool
}

// parseFastPrimaryEqualityFind parses simple unprojected primary _id equality
// find commands in a single pass without heap allocations. Any command with
// extra options (projection, sort, hint, skip, readConcern, transactions,
// operators, etc.) returns ok=false so the caller runs the general planner.
func parseFastPrimaryEqualityFind(command wire.Document) (fastPrimaryFindRequest, bool) {
	req, ok := parseFastEqualityFind(command)
	if !ok || req.field != "_id" {
		return fastPrimaryFindRequest{}, false
	}
	return fastPrimaryFindRequest{
		collection: req.collection,
		database:   req.database,
		idValue:    req.value,
	}, true
}

// parseFastEqualityFind parses simple unprojected single-field equality find
// commands (either primary _id or a secondary scalar field) in a single pass
// without heap allocations.
func parseFastEqualityFind(command wire.Document) (fastEqualityFindRequest, bool) {
	length, rem, ok := bsoncore.ReadLength(bsoncore.Document(command))
	if !ok || length < 5 || int(length) != len(command) {
		return fastEqualityFindRequest{}, false
	}
	rem = rem[:int(length)-4]
	if len(rem) == 0 || rem[len(rem)-1] != 0x00 {
		return fastEqualityFindRequest{}, false
	}
	rem = rem[:len(rem)-1]

	var (
		colName        string
		dbName         string
		filterDoc      bsoncore.Document
		limitVal       int64
		hasFind        bool
		hasDB          bool
		hasFilter      bool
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
			return fastEqualityFindRequest{}, false
		}
		nul := bytes.IndexByte(elem[1:], 0)
		if nul < 0 {
			return fastEqualityFindRequest{}, false
		}
		keyBytes := elem[1 : 1+nul]
		valType := bsoncore.Type(elem[0])
		valBytes := elem[2+nul:]

		switch string(keyBytes) {
		case "find":
			if hasFind || valType != bsoncore.TypeString {
				return fastEqualityFindRequest{}, false
			}
			s, _, ok := bsoncore.ReadString(valBytes)
			if !ok || s == "" {
				return fastEqualityFindRequest{}, false
			}
			colName = s
			hasFind = true
		case "$db":
			if hasDB || valType != bsoncore.TypeString {
				return fastEqualityFindRequest{}, false
			}
			s, _, ok := bsoncore.ReadString(valBytes)
			if !ok || s == "" {
				return fastEqualityFindRequest{}, false
			}
			dbName = s
			hasDB = true
		case "filter":
			if hasFilter || valType != bsoncore.TypeEmbeddedDocument {
				return fastEqualityFindRequest{}, false
			}
			doc, _, ok := bsoncore.ReadDocument(valBytes)
			if !ok {
				return fastEqualityFindRequest{}, false
			}
			filterDoc = doc
			hasFilter = true
		case "limit":
			if hasLimit {
				return fastEqualityFindRequest{}, false
			}
			switch valType {
			case bsoncore.TypeInt32:
				v, _, ok := bsoncore.ReadInt32(valBytes)
				if !ok || v < 0 {
					return fastEqualityFindRequest{}, false
				}
				limitVal = int64(v)
			case bsoncore.TypeInt64:
				v, _, ok := bsoncore.ReadInt64(valBytes)
				if !ok || v < 0 || v > math.MaxInt32 {
					return fastEqualityFindRequest{}, false
				}
				limitVal = v
			default:
				return fastEqualityFindRequest{}, false
			}
			hasLimit = true
		case "batchSize":
			if hasBatch {
				return fastEqualityFindRequest{}, false
			}
			switch valType {
			case bsoncore.TypeInt32:
				v, _, ok := bsoncore.ReadInt32(valBytes)
				if !ok || v < 1 {
					return fastEqualityFindRequest{}, false
				}
			case bsoncore.TypeInt64:
				v, _, ok := bsoncore.ReadInt64(valBytes)
				if !ok || v < 1 || v > math.MaxInt32 {
					return fastEqualityFindRequest{}, false
				}
			default:
				return fastEqualityFindRequest{}, false
			}
			hasBatch = true
		case "singleBatch":
			if hasSingleB || valType != bsoncore.TypeBoolean {
				return fastEqualityFindRequest{}, false
			}
			if _, _, ok := bsoncore.ReadBoolean(valBytes); !ok {
				return fastEqualityFindRequest{}, false
			}
			hasSingleB = true
		case "lsid":
			if hasLSID || valType != bsoncore.TypeEmbeddedDocument {
				return fastEqualityFindRequest{}, false
			}
			if _, _, ok := bsoncore.ReadDocument(valBytes); !ok {
				return fastEqualityFindRequest{}, false
			}
			hasLSID = true
		case "$readPreference":
			if hasReadPref || valType != bsoncore.TypeEmbeddedDocument {
				return fastEqualityFindRequest{}, false
			}
			if _, _, ok := bsoncore.ReadDocument(valBytes); !ok {
				return fastEqualityFindRequest{}, false
			}
			hasReadPref = true
		case "$clusterTime":
			if hasClusterTime || valType != bsoncore.TypeEmbeddedDocument {
				return fastEqualityFindRequest{}, false
			}
			if _, _, ok := bsoncore.ReadDocument(valBytes); !ok {
				return fastEqualityFindRequest{}, false
			}
			hasClusterTime = true
		case "maxTimeMS":
			if hasMaxTimeMS {
				return fastEqualityFindRequest{}, false
			}
			switch valType {
			case bsoncore.TypeInt32:
				v, _, ok := bsoncore.ReadInt32(valBytes)
				if !ok || v <= 0 {
					return fastEqualityFindRequest{}, false
				}
			case bsoncore.TypeInt64:
				v, _, ok := bsoncore.ReadInt64(valBytes)
				if !ok || v <= 0 {
					return fastEqualityFindRequest{}, false
				}
			default:
				return fastEqualityFindRequest{}, false
			}
			hasMaxTimeMS = true
		default:
			return fastEqualityFindRequest{}, false
		}
		rem = next
	}

	if !hasFind || !hasDB || !hasFilter {
		return fastEqualityFindRequest{}, false
	}

	field, val, ok := parseSingleEqualityFilter(filterDoc)
	if !ok {
		return fastEqualityFindRequest{}, false
	}

	return fastEqualityFindRequest{
		collection: colName,
		database:   dbName,
		field:      field,
		value:      val,
		limit:      limitVal,
		hasLimit:   hasLimit,
	}, true
}

func parseSingleEqualityFilter(filterDoc bsoncore.Document) (string, bson.RawValue, bool) {
	length, rem, ok := bsoncore.ReadLength(filterDoc)
	if !ok || length < 5 || int(length) != len(filterDoc) {
		return "", bson.RawValue{}, false
	}
	rem = rem[:int(length)-4]
	if len(rem) == 0 || rem[len(rem)-1] != 0x00 {
		return "", bson.RawValue{}, false
	}
	rem = rem[:len(rem)-1]
	if len(rem) == 0 {
		return "", bson.RawValue{}, false
	}
	elem, next, ok := bsoncore.ReadElement(rem)
	if !ok || len(next) != 0 || len(elem) < 2 {
		return "", bson.RawValue{}, false
	}
	nul := bytes.IndexByte(elem[1:], 0)
	if nul <= 0 {
		return "", bson.RawValue{}, false
	}
	fieldBytes := elem[1 : 1+nul]
	valType := bson.Type(elem[0])
	val := bson.RawValue{
		Type:  valType,
		Value: elem[2+nul:],
	}
	if nul == 3 && fieldBytes[0] == '_' && fieldBytes[1] == 'i' && fieldBytes[2] == 'd' {
		switch valType {
		case bson.TypeString, bson.TypeObjectID, bson.TypeBoolean, bson.TypeBinary, bson.TypeDateTime, bson.TypeTimestamp:
			return "_id", val, true
		default:
			// Conservatively fall back for numeric types (cross-type equality),
			// embedded documents (operators / subdocs), arrays, regex, null, etc.
			return "", bson.RawValue{}, false
		}
	}
	if fieldBytes[0] == '$' {
		return "", bson.RawValue{}, false
	}
	if !isPureIndexedEqualityScalarType(valType) || rawValueIsNaN(val) {
		return "", bson.RawValue{}, false
	}
	field := string(fieldBytes)
	if err := validateMongoDocumentPath(field); err != nil {
		return "", bson.RawValue{}, false
	}
	return field, val, true
}

// tryFastEqualityFindMsgResponseInto serves simple unprojected single-field
// equality find commands (either primary _id or a secondary indexed scalar
// field with limit: 1) directly into dst without opening a CollectionReadView,
// copying CollectionMeta/IndexDefinitions, or allocating intermediate planner
// or cursor structures.
func (s *Server) tryFastEqualityFindMsgResponseInto(ctx context.Context, dst []byte, command wire.Document, requestID, responseTo int32) ([]byte, bool, error) {
	if s == nil || s.Collections == nil || s.clusterRouteProviderConfigured() {
		return dst, false, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return dst, false, nil
	}
	req, ok := parseFastEqualityFind(command)
	if !ok {
		return dst, false, nil
	}
	if req.field == "_id" {
		return s.tryFastPrimaryEqualityFindParsedInto(dst, req, requestID, responseTo)
	}
	return s.tryFastSecondaryEqualityFindParsedInto(dst, req, requestID, responseTo)
}

// tryFastPrimaryEqualityFindMsgResponseInto serves simple unprojected primary
// _id equality find commands directly into dst.
func (s *Server) tryFastPrimaryEqualityFindMsgResponseInto(ctx context.Context, dst []byte, command wire.Document, requestID, responseTo int32) ([]byte, bool, error) {
	if s == nil || s.Collections == nil || s.clusterRouteProviderConfigured() {
		return dst, false, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return dst, false, nil
	}
	req, ok := parseFastEqualityFind(command)
	if !ok || req.field != "_id" {
		return dst, false, nil
	}
	return s.tryFastPrimaryEqualityFindParsedInto(dst, req, requestID, responseTo)
}

func (s *Server) tryFastPrimaryEqualityFindParsedInto(dst []byte, req fastEqualityFindRequest, requestID, responseTo int32) ([]byte, bool, error) {
	ns, err := gatewayCollectionName(req.database, req.collection)
	if err != nil {
		return dst, false, nil
	}
	col, err := s.openCollectionCached(ns)
	if errors.Is(err, collections.ErrCollectionNotFound) {
		msg, encErr := appendSingleDocCursorMsgResponseInto(dst, requestID, responseTo, ns, nil, false, int(s.maxMessageLength()))
		return msg, true, encErr
	}
	if err != nil {
		return dst, false, nil
	}

	var keyStack [128]byte
	key, err := encodePrimaryKeyInto(keyStack[:0], req.value)
	if err != nil {
		return dst, false, nil
	}

	bufPtr := fastPrimaryFindDocBufPool.Get().(*[]byte)
	docBuf := (*bufPtr)[:0]
	stored, format, found, err := col.GetIntoWithFormat(key, docBuf)
	if err != nil {
		if cap(stored) <= fastPrimaryFindDocBufMaxCap {
			*bufPtr = stored[:0]
			fastPrimaryFindDocBufPool.Put(bufPtr)
		}
		if errors.Is(err, collections.ErrCollectionNotFound) {
			msg, encErr := appendSingleDocCursorMsgResponseInto(dst, requestID, responseTo, ns, nil, false, int(s.maxMessageLength()))
			return msg, true, encErr
		}
		return dst, false, nil
	}
	if !found {
		if cap(stored) <= fastPrimaryFindDocBufMaxCap {
			*bufPtr = stored[:0]
			fastPrimaryFindDocBufPool.Put(bufPtr)
		}
		msg, encErr := appendSingleDocCursorMsgResponseInto(dst, requestID, responseTo, ns, nil, false, int(s.maxMessageLength()))
		return msg, true, encErr
	}
	if format != collections.DocumentFormatBSON {
		if cap(stored) <= fastPrimaryFindDocBufMaxCap {
			*bufPtr = stored[:0]
			fastPrimaryFindDocBufPool.Put(bufPtr)
		}
		return dst, false, nil
	}
	if findBatchOverheadBytes+findBatchDocumentBytes(wire.Document(stored), 0) > s.maxFindBatchBytes() {
		if cap(stored) <= fastPrimaryFindDocBufMaxCap {
			*bufPtr = stored[:0]
			fastPrimaryFindDocBufPool.Put(bufPtr)
		}
		return dst, false, nil
	}

	msg, encErr := appendSingleDocCursorMsgResponseInto(dst, requestID, responseTo, ns, stored, true, int(s.maxMessageLength()))
	if cap(stored) <= fastPrimaryFindDocBufMaxCap {
		*bufPtr = stored[:0]
		fastPrimaryFindDocBufPool.Put(bufPtr)
	}
	return msg, true, encErr
}

func (s *Server) tryFastSecondaryEqualityFindParsedInto(dst []byte, req fastEqualityFindRequest, requestID, responseTo int32) ([]byte, bool, error) {
	if !req.hasLimit || req.limit != 1 {
		return dst, false, nil
	}
	if maxDocs := s.maxFindScanDocuments(); maxDocs > 0 && int(req.limit) > maxDocs {
		return dst, false, nil
	}
	ns, err := gatewayCollectionName(req.database, req.collection)
	if err != nil {
		return dst, false, nil
	}
	col, err := s.openCollectionCached(ns)
	if errors.Is(err, collections.ErrCollectionNotFound) {
		msg, encErr := appendSingleDocCursorMsgResponseInto(dst, requestID, responseTo, ns, nil, false, int(s.maxMessageLength()))
		return msg, true, encErr
	}
	if err != nil {
		return dst, false, nil
	}

	var (
		indexName string
		rangeOpts collections.IndexRangeOptions
		matched   bool
	)
	inspected, inspectErr := col.InspectNativeMeta(func(meta *collections.CollectionMeta) error {
		if meta == nil || meta.Options.DocumentFormat != collections.DocumentFormatBSON {
			return nil
		}
		for _, idx := range meta.Indexes {
			if !legacyFindPlannerIndexUsable(idx) || idx.Field != req.field {
				continue
			}
			scalar, ok := indexScalarForBSONValue(req.value, idx.ValueType)
			if !ok {
				return nil
			}
			indexName = idx.Name
			rangeOpts = collections.IndexRangeOptions{
				Lower: collections.IndexRangeBound{Value: scalar, Inclusive: true},
				Upper: collections.IndexRangeBound{Value: scalar, Inclusive: true},
				Limit: 1,
			}
			matched = true
			return nil
		}
		return nil
	})
	if errors.Is(inspectErr, collections.ErrCollectionNotFound) {
		msg, encErr := appendSingleDocCursorMsgResponseInto(dst, requestID, responseTo, ns, nil, false, int(s.maxMessageLength()))
		return msg, true, encErr
	}
	if inspectErr != nil || !inspected || !matched {
		return dst, false, nil
	}

	base := len(dst)
	maxMsgLen := int(s.maxMessageLength())
	if maxMsgLen <= 0 || maxMsgLen > wire.DefaultMaxMessageLength {
		maxMsgLen = wire.DefaultMaxMessageLength
	}
	maxBatchBytes := s.maxFindBatchBytes()
	if maxMsgLen > findBatchResponseReserveBytes && maxBatchBytes > maxMsgLen-findBatchResponseReserveBytes {
		maxBatchBytes = maxMsgLen - findBatchResponseReserveBytes
	}
	var (
		msg    []byte
		encErr error
		found  bool
		tooBig bool
	)
	_, scanErr := col.ScanBorrowedDocumentsByIndexRange(indexName, rangeOpts, func(record collections.BorrowedDocumentRecord) (bool, error) {
		if len(record.Document) == 0 {
			return true, nil
		}
		if findBatchOverheadBytes+findBatchDocumentBytes(wire.Document(record.Document), 0) > maxBatchBytes {
			tooBig = true
			return false, nil
		}
		found = true
		msg, encErr = appendSingleDocCursorMsgResponseInto(dst, requestID, responseTo, ns, record.Document, true, maxMsgLen)
		return false, nil
	})
	if scanErr != nil {
		if errors.Is(scanErr, collections.ErrCollectionNotFound) {
			msg, encErr = appendSingleDocCursorMsgResponseInto(dst[:base], requestID, responseTo, ns, nil, false, maxMsgLen)
			if encErr != nil {
				return dst[:base], false, nil
			}
			return msg, true, nil
		}
		return dst[:base], false, nil
	}
	if tooBig || encErr != nil {
		return dst[:base], false, nil
	}
	if !found {
		msg, encErr = appendSingleDocCursorMsgResponseInto(dst[:base], requestID, responseTo, ns, nil, false, maxMsgLen)
		if encErr != nil {
			return dst[:base], false, nil
		}
		return msg, true, nil
	}
	return msg, true, nil
}

func appendSingleDocCursorMsgResponseInto(dst []byte, requestID, responseTo int32, ns string, doc []byte, hasDoc bool, maxMessageLength int) ([]byte, error) {
	if maxMessageLength <= 0 || maxMessageLength > wire.DefaultMaxMessageLength {
		maxMessageLength = wire.DefaultMaxMessageLength
	}
	batchBytes := findBatchOverheadBytes
	if hasDoc {
		batchBytes += findBatchDocumentBytes(wire.Document(doc), 0)
	}
	need := cursorDocumentsMsgResponseLength(ns, "firstBatch", batchBytes)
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
	msg = bsoncore.AppendInt64Element(msg, "id", 0)
	msg = bsoncore.AppendStringElement(msg, "ns", ns)
	batchIdx, msg := bsoncore.AppendArrayElementStart(msg, "firstBatch")
	if hasDoc {
		msg = bsoncore.AppendDocumentElement(msg, "0", doc)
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
