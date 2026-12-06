package nativewire

import "math"

// TxnPutMode selects the staged mutation semantics for CommandTxnPut.
type TxnPutMode uint8

const (
	TxnPutModeInsert  TxnPutMode = 1
	TxnPutModeReplace TxnPutMode = 2
	TxnPutModeUpdate  TxnPutMode = 3
)

const (
	beginTxnFlagReadOnly     uint8 = 1 << 0
	beginTxnFlagTrackReadSet uint8 = 1 << 1
	beginTxnKnownFlagsMask   uint8 = beginTxnFlagReadOnly | beginTxnFlagTrackReadSet

	txnPutRespFlagFound    uint8 = 1 << 0
	txnPutRespFlagModified uint8 = 1 << 1
	txnPutRespKnownFlags   uint8 = txnPutRespFlagFound | txnPutRespFlagModified

	watchEventFlagFullDocumentNull uint8 = 1 << 0
	watchEventKnownFlags           uint8 = watchEventFlagFullDocumentNull
)

// BeginTxnRequest configures CommandBeginTxn.
type BeginTxnRequest struct {
	ReadOnly     bool
	TrackReadSet bool
}

// BeginTxnResponse is the payload for CommandBeginTxn.
type BeginTxnResponse struct {
	TxnID uint64
}

// TxnGetRequest is the payload for CommandTxnGet.
type TxnGetRequest struct {
	TxnID      uint64
	Collection string
	DocID      []byte
}

// TxnGetResponse is the payload for CommandTxnGet.
type TxnGetResponse struct {
	Found bool
	Doc   []byte
}

// TxnPutRequest is the payload for CommandTxnPut.
type TxnPutRequest struct {
	TxnID      uint64
	Mode       TxnPutMode
	Collection string
	DocID      []byte
	Doc        []byte
}

// TxnPutResponse is the payload for CommandTxnPut.
type TxnPutResponse struct {
	Found    bool
	Modified bool
}

// TxnDeleteRequest is the payload for CommandTxnDelete.
type TxnDeleteRequest struct {
	TxnID      uint64
	Collection string
	DocID      []byte
}

// TxnDeleteResponse is the payload for CommandTxnDelete.
type TxnDeleteResponse struct {
	Deleted bool
}

// TxnCommitRequest is the payload for CommandTxnCommit.
type TxnCommitRequest struct {
	TxnID uint64
}

// TxnAbortRequest is the payload for CommandTxnAbort.
type TxnAbortRequest struct {
	TxnID uint64
}

// WatchOpenRequest is the payload for CommandWatchOpen.
type WatchOpenRequest struct {
	Collection       string
	CollectionPrefix string
	ResumeAfter      []byte
	StartAfter       []byte
	FullDocument     string
	BufferSize       uint32
}

// WatchOpenResponse is the payload for CommandWatchOpen.
type WatchOpenResponse struct {
	WatchID     uint64
	ResumeToken []byte
}

// WatchNextRequest is the payload for CommandWatchNext.
type WatchNextRequest struct {
	WatchID   uint64
	MaxBatch  uint32
	MaxTimeMS uint32
}

// WatchEventPayload is one change event encoded inside WatchNextResponse.
type WatchEventPayload struct {
	Token               []byte
	OperationType       string
	Collection          string
	ToCollection        string
	DocumentID          []byte
	FullDocument        []byte
	PriorDocument       []byte
	ClusterTimeUnixNano int64
	CommittedLSN        uint64
	FullDocumentNull    bool
}

// WatchNextResponse is the payload for CommandWatchNext.
type WatchNextResponse struct {
	PostBatchResumeToken []byte
	Events               []WatchEventPayload
}

// WatchCloseRequest is the payload for CommandWatchClose.
type WatchCloseRequest struct {
	WatchID uint64
}

// WatchCloseResponse is the payload for CommandWatchClose.
type WatchCloseResponse struct {
	Closed bool
}

func appendLenPrefixedBytes(dst, b []byte) []byte {
	dst = appendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

func appendLenPrefixedString(dst []byte, s string) []byte {
	dst = appendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func readLenPrefixedBytes(src []byte, off *int, maxLen uint64) ([]byte, error) {
	n, consumed, err := readUvarint(src[*off:])
	if err != nil {
		return nil, err
	}
	*off += consumed
	if n > maxLen {
		return nil, protocolError(ErrResourceExhausted, "field length %d exceeds limit %d", n, maxLen)
	}
	if n > uint64(maxInt) || n > uint64(len(src)-*off) {
		return nil, protocolError(ErrMalformedFrame, "truncated length-prefixed field")
	}
	if n == 0 {
		return nil, nil
	}
	out := make([]byte, int(n))
	copy(out, src[*off:*off+int(n)])
	*off += int(n)
	return out, nil
}

func readLenPrefixedString(src []byte, off *int, maxLen uint64) (string, error) {
	n, consumed, err := readUvarint(src[*off:])
	if err != nil {
		return "", err
	}
	*off += consumed
	if n > maxLen {
		return "", protocolError(ErrResourceExhausted, "string length %d exceeds limit %d", n, maxLen)
	}
	if n > uint64(maxInt) || n > uint64(len(src)-*off) {
		return "", protocolError(ErrMalformedFrame, "truncated length-prefixed string")
	}
	if n == 0 {
		return "", nil
	}
	s := string(src[*off : *off+int(n)])
	*off += int(n)
	return s, nil
}

func readUint64Field(src []byte, off *int) (uint64, error) {
	v, consumed, err := readUvarint(src[*off:])
	if err != nil {
		return 0, err
	}
	*off += consumed
	return v, nil
}

func readUint32Field(src []byte, off *int) (uint32, error) {
	v, err := readUint64Field(src, off)
	if err != nil {
		return 0, err
	}
	if v > math.MaxUint32 {
		return 0, protocolError(ErrMalformedFrame, "uint32 field overflow: %d", v)
	}
	return uint32(v), nil
}

func readSingleByte(src []byte, off *int) (byte, error) {
	if *off >= len(src) {
		return 0, protocolError(ErrMalformedFrame, "truncated byte field")
	}
	b := src[*off]
	*off++
	return b, nil
}

func ensureNoTrailingBytes(src []byte, off int, label string) error {
	if off != len(src) {
		return protocolError(ErrMalformedFrame, "%s has %d trailing bytes", label, len(src)-off)
	}
	return nil
}

// AppendBeginTxnRequest encodes req into dst.
func AppendBeginTxnRequest(dst []byte, req BeginTxnRequest) []byte {
	var flags uint8
	if req.ReadOnly {
		flags |= beginTxnFlagReadOnly
	}
	if req.TrackReadSet {
		flags |= beginTxnFlagTrackReadSet
	}
	return append(dst, flags)
}

// DecodeBeginTxnRequest decodes BeginTxnRequest from src.
func DecodeBeginTxnRequest(src []byte) (BeginTxnRequest, error) {
	if len(src) == 0 {
		return BeginTxnRequest{}, nil
	}
	off := 0
	flags, err := readSingleByte(src, &off)
	if err != nil {
		return BeginTxnRequest{}, err
	}
	if flags&^beginTxnKnownFlagsMask != 0 {
		return BeginTxnRequest{}, protocolError(ErrUnsupportedFeature, "unknown begin_txn flags 0x%02x", flags)
	}
	if err := ensureNoTrailingBytes(src, off, "begin_txn_request"); err != nil {
		return BeginTxnRequest{}, err
	}
	return BeginTxnRequest{
		ReadOnly:     flags&beginTxnFlagReadOnly != 0,
		TrackReadSet: flags&beginTxnFlagTrackReadSet != 0,
	}, nil
}

// AppendBeginTxnResponse encodes resp into dst.
func AppendBeginTxnResponse(dst []byte, resp BeginTxnResponse) []byte {
	return appendUvarint(dst, resp.TxnID)
}

// DecodeBeginTxnResponse decodes BeginTxnResponse from src.
func DecodeBeginTxnResponse(src []byte) (BeginTxnResponse, error) {
	off := 0
	id, err := readUint64Field(src, &off)
	if err != nil {
		return BeginTxnResponse{}, err
	}
	if err := ensureNoTrailingBytes(src, off, "begin_txn_response"); err != nil {
		return BeginTxnResponse{}, err
	}
	return BeginTxnResponse{TxnID: id}, nil
}

// AppendTxnGetRequest encodes req into dst.
func AppendTxnGetRequest(dst []byte, req TxnGetRequest) []byte {
	dst = appendUvarint(dst, req.TxnID)
	dst = appendLenPrefixedString(dst, req.Collection)
	dst = appendLenPrefixedBytes(dst, req.DocID)
	return dst
}

// DecodeTxnGetRequest decodes TxnGetRequest from src.
func DecodeTxnGetRequest(src []byte, limits Limits) (TxnGetRequest, error) {
	limits = limits.withDefaults()
	off := 0
	id, err := readUint64Field(src, &off)
	if err != nil {
		return TxnGetRequest{}, err
	}
	col, err := readLenPrefixedString(src, &off, limits.MaxSectionLen)
	if err != nil {
		return TxnGetRequest{}, err
	}
	docID, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
	if err != nil {
		return TxnGetRequest{}, err
	}
	if err := ensureNoTrailingBytes(src, off, "txn_get_request"); err != nil {
		return TxnGetRequest{}, err
	}
	return TxnGetRequest{TxnID: id, Collection: col, DocID: docID}, nil
}

// AppendTxnGetResponse encodes resp into dst.
func AppendTxnGetResponse(dst []byte, resp TxnGetResponse) []byte {
	if !resp.Found {
		return append(dst, 0)
	}
	dst = append(dst, 1)
	return appendLenPrefixedBytes(dst, resp.Doc)
}

// DecodeTxnGetResponse decodes TxnGetResponse from src.
func DecodeTxnGetResponse(src []byte, limits Limits) (TxnGetResponse, error) {
	limits = limits.withDefaults()
	off := 0
	foundByte, err := readSingleByte(src, &off)
	if err != nil {
		return TxnGetResponse{}, err
	}
	if foundByte > 1 {
		return TxnGetResponse{}, protocolError(ErrMalformedFrame, "invalid txn_get found byte %d", foundByte)
	}
	if foundByte == 0 {
		if err := ensureNoTrailingBytes(src, off, "txn_get_response"); err != nil {
			return TxnGetResponse{}, err
		}
		return TxnGetResponse{Found: false}, nil
	}
	doc, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
	if err != nil {
		return TxnGetResponse{}, err
	}
	if err := ensureNoTrailingBytes(src, off, "txn_get_response"); err != nil {
		return TxnGetResponse{}, err
	}
	return TxnGetResponse{Found: true, Doc: doc}, nil
}

// AppendTxnPutRequest encodes req into dst.
func AppendTxnPutRequest(dst []byte, req TxnPutRequest) []byte {
	dst = appendUvarint(dst, req.TxnID)
	dst = append(dst, byte(req.Mode))
	dst = appendLenPrefixedString(dst, req.Collection)
	dst = appendLenPrefixedBytes(dst, req.DocID)
	dst = appendLenPrefixedBytes(dst, req.Doc)
	return dst
}

// DecodeTxnPutRequest decodes TxnPutRequest from src.
func DecodeTxnPutRequest(src []byte, limits Limits) (TxnPutRequest, error) {
	limits = limits.withDefaults()
	off := 0
	id, err := readUint64Field(src, &off)
	if err != nil {
		return TxnPutRequest{}, err
	}
	modeByte, err := readSingleByte(src, &off)
	if err != nil {
		return TxnPutRequest{}, err
	}
	mode := TxnPutMode(modeByte)
	switch mode {
	case TxnPutModeInsert, TxnPutModeReplace, TxnPutModeUpdate:
	default:
		return TxnPutRequest{}, protocolError(ErrInvalidCommand, "unknown txn_put mode %d", modeByte)
	}
	col, err := readLenPrefixedString(src, &off, limits.MaxSectionLen)
	if err != nil {
		return TxnPutRequest{}, err
	}
	docID, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
	if err != nil {
		return TxnPutRequest{}, err
	}
	doc, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
	if err != nil {
		return TxnPutRequest{}, err
	}
	if err := ensureNoTrailingBytes(src, off, "txn_put_request"); err != nil {
		return TxnPutRequest{}, err
	}
	return TxnPutRequest{
		TxnID:      id,
		Mode:       mode,
		Collection: col,
		DocID:      docID,
		Doc:        doc,
	}, nil
}

// AppendTxnPutResponse encodes resp into dst.
func AppendTxnPutResponse(dst []byte, resp TxnPutResponse) []byte {
	var flags uint8
	if resp.Found {
		flags |= txnPutRespFlagFound
	}
	if resp.Modified {
		flags |= txnPutRespFlagModified
	}
	return append(dst, flags)
}

// DecodeTxnPutResponse decodes TxnPutResponse from src.
func DecodeTxnPutResponse(src []byte) (TxnPutResponse, error) {
	off := 0
	flags, err := readSingleByte(src, &off)
	if err != nil {
		return TxnPutResponse{}, err
	}
	if flags&^txnPutRespKnownFlags != 0 {
		return TxnPutResponse{}, protocolError(ErrMalformedFrame, "invalid txn_put response flags 0x%02x", flags)
	}
	if err := ensureNoTrailingBytes(src, off, "txn_put_response"); err != nil {
		return TxnPutResponse{}, err
	}
	return TxnPutResponse{
		Found:    flags&txnPutRespFlagFound != 0,
		Modified: flags&txnPutRespFlagModified != 0,
	}, nil
}

// AppendTxnDeleteRequest encodes req into dst.
func AppendTxnDeleteRequest(dst []byte, req TxnDeleteRequest) []byte {
	dst = appendUvarint(dst, req.TxnID)
	dst = appendLenPrefixedString(dst, req.Collection)
	dst = appendLenPrefixedBytes(dst, req.DocID)
	return dst
}

// DecodeTxnDeleteRequest decodes TxnDeleteRequest from src.
func DecodeTxnDeleteRequest(src []byte, limits Limits) (TxnDeleteRequest, error) {
	limits = limits.withDefaults()
	off := 0
	id, err := readUint64Field(src, &off)
	if err != nil {
		return TxnDeleteRequest{}, err
	}
	col, err := readLenPrefixedString(src, &off, limits.MaxSectionLen)
	if err != nil {
		return TxnDeleteRequest{}, err
	}
	docID, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
	if err != nil {
		return TxnDeleteRequest{}, err
	}
	if err := ensureNoTrailingBytes(src, off, "txn_delete_request"); err != nil {
		return TxnDeleteRequest{}, err
	}
	return TxnDeleteRequest{TxnID: id, Collection: col, DocID: docID}, nil
}

// AppendTxnDeleteResponse encodes resp into dst.
func AppendTxnDeleteResponse(dst []byte, resp TxnDeleteResponse) []byte {
	if resp.Deleted {
		return append(dst, 1)
	}
	return append(dst, 0)
}

// DecodeTxnDeleteResponse decodes TxnDeleteResponse from src.
func DecodeTxnDeleteResponse(src []byte) (TxnDeleteResponse, error) {
	off := 0
	b, err := readSingleByte(src, &off)
	if err != nil {
		return TxnDeleteResponse{}, err
	}
	if b > 1 {
		return TxnDeleteResponse{}, protocolError(ErrMalformedFrame, "invalid txn_delete deleted byte %d", b)
	}
	if err := ensureNoTrailingBytes(src, off, "txn_delete_response"); err != nil {
		return TxnDeleteResponse{}, err
	}
	return TxnDeleteResponse{Deleted: b == 1}, nil
}

// AppendTxnCommitRequest encodes req into dst.
func AppendTxnCommitRequest(dst []byte, req TxnCommitRequest) []byte {
	return appendUvarint(dst, req.TxnID)
}

// DecodeTxnCommitRequest decodes TxnCommitRequest from src.
func DecodeTxnCommitRequest(src []byte) (TxnCommitRequest, error) {
	off := 0
	id, err := readUint64Field(src, &off)
	if err != nil {
		return TxnCommitRequest{}, err
	}
	if err := ensureNoTrailingBytes(src, off, "txn_commit_request"); err != nil {
		return TxnCommitRequest{}, err
	}
	return TxnCommitRequest{TxnID: id}, nil
}

// AppendTxnAbortRequest encodes req into dst.
func AppendTxnAbortRequest(dst []byte, req TxnAbortRequest) []byte {
	return appendUvarint(dst, req.TxnID)
}

// DecodeTxnAbortRequest decodes TxnAbortRequest from src.
func DecodeTxnAbortRequest(src []byte) (TxnAbortRequest, error) {
	off := 0
	id, err := readUint64Field(src, &off)
	if err != nil {
		return TxnAbortRequest{}, err
	}
	if err := ensureNoTrailingBytes(src, off, "txn_abort_request"); err != nil {
		return TxnAbortRequest{}, err
	}
	return TxnAbortRequest{TxnID: id}, nil
}

// AppendWatchOpenRequest encodes req into dst.
func AppendWatchOpenRequest(dst []byte, req WatchOpenRequest) []byte {
	dst = appendLenPrefixedString(dst, req.Collection)
	dst = appendLenPrefixedString(dst, req.CollectionPrefix)
	dst = appendLenPrefixedBytes(dst, req.ResumeAfter)
	dst = appendLenPrefixedBytes(dst, req.StartAfter)
	dst = appendLenPrefixedString(dst, req.FullDocument)
	dst = appendUvarint(dst, uint64(req.BufferSize))
	return dst
}

// DecodeWatchOpenRequest decodes WatchOpenRequest from src.
func DecodeWatchOpenRequest(src []byte, limits Limits) (WatchOpenRequest, error) {
	limits = limits.withDefaults()
	off := 0
	col, err := readLenPrefixedString(src, &off, limits.MaxSectionLen)
	if err != nil {
		return WatchOpenRequest{}, err
	}
	prefix, err := readLenPrefixedString(src, &off, limits.MaxSectionLen)
	if err != nil {
		return WatchOpenRequest{}, err
	}
	resumeAfter, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
	if err != nil {
		return WatchOpenRequest{}, err
	}
	startAfter, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
	if err != nil {
		return WatchOpenRequest{}, err
	}
	fullDoc, err := readLenPrefixedString(src, &off, limits.MaxSectionLen)
	if err != nil {
		return WatchOpenRequest{}, err
	}
	bufSize, err := readUint32Field(src, &off)
	if err != nil {
		return WatchOpenRequest{}, err
	}
	if err := ensureNoTrailingBytes(src, off, "watch_open_request"); err != nil {
		return WatchOpenRequest{}, err
	}
	return WatchOpenRequest{
		Collection:       col,
		CollectionPrefix: prefix,
		ResumeAfter:      resumeAfter,
		StartAfter:       startAfter,
		FullDocument:     fullDoc,
		BufferSize:       bufSize,
	}, nil
}

// AppendWatchOpenResponse encodes resp into dst.
func AppendWatchOpenResponse(dst []byte, resp WatchOpenResponse) []byte {
	dst = appendUvarint(dst, resp.WatchID)
	dst = appendLenPrefixedBytes(dst, resp.ResumeToken)
	return dst
}

// DecodeWatchOpenResponse decodes WatchOpenResponse from src.
func DecodeWatchOpenResponse(src []byte, limits Limits) (WatchOpenResponse, error) {
	limits = limits.withDefaults()
	off := 0
	id, err := readUint64Field(src, &off)
	if err != nil {
		return WatchOpenResponse{}, err
	}
	tok, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
	if err != nil {
		return WatchOpenResponse{}, err
	}
	if err := ensureNoTrailingBytes(src, off, "watch_open_response"); err != nil {
		return WatchOpenResponse{}, err
	}
	return WatchOpenResponse{WatchID: id, ResumeToken: tok}, nil
}

// AppendWatchNextRequest encodes req into dst.
func AppendWatchNextRequest(dst []byte, req WatchNextRequest) []byte {
	dst = appendUvarint(dst, req.WatchID)
	dst = appendUvarint(dst, uint64(req.MaxBatch))
	dst = appendUvarint(dst, uint64(req.MaxTimeMS))
	return dst
}

// DecodeWatchNextRequest decodes WatchNextRequest from src.
func DecodeWatchNextRequest(src []byte) (WatchNextRequest, error) {
	off := 0
	id, err := readUint64Field(src, &off)
	if err != nil {
		return WatchNextRequest{}, err
	}
	maxBatch, err := readUint32Field(src, &off)
	if err != nil {
		return WatchNextRequest{}, err
	}
	maxTimeMS, err := readUint32Field(src, &off)
	if err != nil {
		return WatchNextRequest{}, err
	}
	if err := ensureNoTrailingBytes(src, off, "watch_next_request"); err != nil {
		return WatchNextRequest{}, err
	}
	return WatchNextRequest{
		WatchID:   id,
		MaxBatch:  maxBatch,
		MaxTimeMS: maxTimeMS,
	}, nil
}

// AppendWatchNextResponse encodes resp into dst.
func AppendWatchNextResponse(dst []byte, resp WatchNextResponse) []byte {
	dst = appendLenPrefixedBytes(dst, resp.PostBatchResumeToken)
	dst = appendUvarint(dst, uint64(len(resp.Events)))
	for i := range resp.Events {
		ev := &resp.Events[i]
		dst = appendLenPrefixedBytes(dst, ev.Token)
		dst = appendLenPrefixedString(dst, ev.OperationType)
		dst = appendLenPrefixedString(dst, ev.Collection)
		dst = appendLenPrefixedString(dst, ev.ToCollection)
		dst = appendLenPrefixedBytes(dst, ev.DocumentID)
		dst = appendLenPrefixedBytes(dst, ev.FullDocument)
		dst = appendLenPrefixedBytes(dst, ev.PriorDocument)
		dst = appendUvarint(dst, uint64(ev.ClusterTimeUnixNano))
		dst = appendUvarint(dst, ev.CommittedLSN)
		var flags uint8
		if ev.FullDocumentNull {
			flags |= watchEventFlagFullDocumentNull
		}
		dst = append(dst, flags)
	}
	return dst
}

// DecodeWatchNextResponse decodes WatchNextResponse from src.
func DecodeWatchNextResponse(src []byte, limits Limits) (WatchNextResponse, error) {
	limits = limits.withDefaults()
	off := 0
	postTok, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
	if err != nil {
		return WatchNextResponse{}, err
	}
	countU64, err := readUint64Field(src, &off)
	if err != nil {
		return WatchNextResponse{}, err
	}
	if countU64 > uint64(limits.MaxByteVectorItems) || countU64 > uint64(maxInt) {
		return WatchNextResponse{}, protocolError(ErrResourceExhausted, "watch_next event count %d exceeds limit %d", countU64, limits.MaxByteVectorItems)
	}
	// Each event consumes at least 10 bytes (9 varints + 1 flags byte).
	if countU64 > uint64(len(src)-off)/10 {
		return WatchNextResponse{}, protocolError(ErrMalformedFrame, "watch_next event count %d exceeds remaining payload", countU64)
	}
	var events []WatchEventPayload
	if countU64 > 0 {
		events = make([]WatchEventPayload, int(countU64))
	}
	for i := 0; i < int(countU64); i++ {
		tok, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
		if err != nil {
			return WatchNextResponse{}, err
		}
		opType, err := readLenPrefixedString(src, &off, limits.MaxSectionLen)
		if err != nil {
			return WatchNextResponse{}, err
		}
		col, err := readLenPrefixedString(src, &off, limits.MaxSectionLen)
		if err != nil {
			return WatchNextResponse{}, err
		}
		toCol, err := readLenPrefixedString(src, &off, limits.MaxSectionLen)
		if err != nil {
			return WatchNextResponse{}, err
		}
		docID, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
		if err != nil {
			return WatchNextResponse{}, err
		}
		fullDoc, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
		if err != nil {
			return WatchNextResponse{}, err
		}
		priorDoc, err := readLenPrefixedBytes(src, &off, limits.MaxSectionLen)
		if err != nil {
			return WatchNextResponse{}, err
		}
		clusterTimeU64, err := readUint64Field(src, &off)
		if err != nil {
			return WatchNextResponse{}, err
		}
		committedLSN, err := readUint64Field(src, &off)
		if err != nil {
			return WatchNextResponse{}, err
		}
		flags, err := readSingleByte(src, &off)
		if err != nil {
			return WatchNextResponse{}, err
		}
		if flags&^watchEventKnownFlags != 0 {
			return WatchNextResponse{}, protocolError(ErrMalformedFrame, "invalid watch_event flags 0x%02x", flags)
		}
		events[i] = WatchEventPayload{
			Token:               tok,
			OperationType:       opType,
			Collection:          col,
			ToCollection:        toCol,
			DocumentID:          docID,
			FullDocument:        fullDoc,
			PriorDocument:       priorDoc,
			ClusterTimeUnixNano: int64(clusterTimeU64),
			CommittedLSN:        committedLSN,
			FullDocumentNull:    flags&watchEventFlagFullDocumentNull != 0,
		}
	}
	if err := ensureNoTrailingBytes(src, off, "watch_next_response"); err != nil {
		return WatchNextResponse{}, err
	}
	return WatchNextResponse{
		PostBatchResumeToken: postTok,
		Events:               events,
	}, nil
}

// AppendWatchCloseRequest encodes req into dst.
func AppendWatchCloseRequest(dst []byte, req WatchCloseRequest) []byte {
	return appendUvarint(dst, req.WatchID)
}

// DecodeWatchCloseRequest decodes WatchCloseRequest from src.
func DecodeWatchCloseRequest(src []byte) (WatchCloseRequest, error) {
	off := 0
	id, err := readUint64Field(src, &off)
	if err != nil {
		return WatchCloseRequest{}, err
	}
	if err := ensureNoTrailingBytes(src, off, "watch_close_request"); err != nil {
		return WatchCloseRequest{}, err
	}
	return WatchCloseRequest{WatchID: id}, nil
}

// AppendWatchCloseResponse encodes resp into dst.
func AppendWatchCloseResponse(dst []byte, resp WatchCloseResponse) []byte {
	if resp.Closed {
		return append(dst, 1)
	}
	return append(dst, 0)
}

// DecodeWatchCloseResponse decodes WatchCloseResponse from src.
func DecodeWatchCloseResponse(src []byte) (WatchCloseResponse, error) {
	off := 0
	b, err := readSingleByte(src, &off)
	if err != nil {
		return WatchCloseResponse{}, err
	}
	if b > 1 {
		return WatchCloseResponse{}, protocolError(ErrMalformedFrame, "invalid watch_close closed byte %d", b)
	}
	if err := ensureNoTrailingBytes(src, off, "watch_close_response"); err != nil {
		return WatchCloseResponse{}, err
	}
	return WatchCloseResponse{Closed: b == 1}, nil
}
