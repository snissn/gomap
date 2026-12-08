package pgwire

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

const (
	// DefaultMaxFrameBytes is the default maximum incoming PG wire frame length (64 MiB).
	DefaultMaxFrameBytes = 64 << 20

	// ProtocolVersion30 is PostgreSQL Wire Protocol v3.0 (3 << 16).
	ProtocolVersion30 uint32 = 196608
	// SSLRequestCode is the PostgreSQL SSLRequest startup code.
	SSLRequestCode uint32 = 80877103
	// CancelRequestCode is the PostgreSQL CancelRequest startup code.
	CancelRequestCode uint32 = 80877102
	// GSSENCRequestCode is the PostgreSQL GSSAPI encryption request code.
	GSSENCRequestCode uint32 = 80877104
)

// PostgreSQL type OID constants.
const (
	OIDBool         uint32 = 16
	OIDBytea        uint32 = 17
	OIDName         uint32 = 19
	OIDInt8         uint32 = 20
	OIDInt2         uint32 = 21
	OIDInt4         uint32 = 23
	OIDText         uint32 = 25
	OIDJSON         uint32 = 114
	OIDJSONArray    uint32 = 199
	OIDFloat4       uint32 = 700
	OIDFloat8       uint32 = 701
	OIDBoolArray    uint32 = 1000
	OIDByteaArray   uint32 = 1001
	OIDNameArray    uint32 = 1003
	OIDInt2Array    uint32 = 1005
	OIDInt4Array    uint32 = 1007
	OIDTextArray    uint32 = 1009
	OIDInt8Array    uint32 = 1016
	OIDFloat4Array  uint32 = 1021
	OIDFloat8Array  uint32 = 1022
	OIDArrayOID     uint32 = 1028
	OIDVarchar      uint32 = 1043
	OIDNumericArray uint32 = 1231
	OIDJSONB        uint32 = 3802
	OIDJSONBArray   uint32 = 3807
)

// PostgreSQL wire format codes.
const (
	FormatText   int16 = 0
	FormatBinary int16 = 1
)

// PostgreSQL SQLSTATE error codes.
const (
	SQLStateSyntaxError            = "42601"
	SQLStateFeatureNotSupported    = "0A000"
	SQLStateSerializationFailure   = "40001"
	SQLStateUniqueViolation        = "23505"
	SQLStateReadOnlySQLTransaction = "25006"
	SQLStateNoActiveSQLTransaction = "25P01"
	SQLStateInFailedTxn            = "25P02"
	SQLStateInvalidSavepointSpec   = "3B001"
	SQLStateUndefinedTable         = "42P01"
	SQLStateUndefinedObject        = "42704"
	SQLStateInvalidColumnReference = "42P10"
	SQLStateCardinalityViolation   = "21000"
	SQLStateNotNullViolation       = "23502"
	SQLStateForeignKeyViolation    = "23503"
	SQLStateCheckViolation         = "23514"
	SQLStateInvalidParameter       = "22023"
	SQLStateInvalidTextRepr        = "22P02"
	SQLStateProgramLimitExceeded   = "54000"
	SQLStateLockNotAvailable       = "55P03"
	SQLStateQueryCanceled          = "57014"
	SQLStateProtocolViolation      = "08P01"
	SQLStateInternalError          = "XX000"
)

// Frontend message type bytes.
const (
	msgQuery     byte = 'Q'
	msgParse     byte = 'P'
	msgBind      byte = 'B'
	msgDescribe  byte = 'D'
	msgExecute   byte = 'E'
	msgClose     byte = 'C'
	msgSync      byte = 'S'
	msgFlush     byte = 'H'
	msgTerminate byte = 'X'
	msgCopyData  byte = 'd'
	msgCopyDone  byte = 'c'
	msgCopyFail  byte = 'f'
)

// Backend message type bytes.
const (
	respAuth             byte = 'R'
	respParamStatus      byte = 'S'
	respBackendKeyData   byte = 'K'
	respReadyForQuery    byte = 'Z'
	respRowDescription   byte = 'T'
	respDataRow          byte = 'D'
	respCommandComplete  byte = 'C'
	respEmptyQuery       byte = 'I'
	respError            byte = 'E'
	respParseComplete    byte = '1'
	respBindComplete     byte = '2'
	respCloseComplete    byte = '3'
	respNoData           byte = 'n'
	respParamDescription byte = 't'
	respPortalSuspended  byte = 's'
	respCopyInResponse   byte = 'G'
)

// PGError represents a PostgreSQL wire protocol error with a 5-char SQLSTATE code.
type PGError struct {
	Code    string
	Message string
}

func (e *PGError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("ERROR: %s (SQLSTATE %s)", e.Message, e.Code)
}

// ErrFrameTooLarge is returned when an incoming PG wire frame exceeds MaxFrameBytes.
var ErrFrameTooLarge = &PGError{
	Code:    SQLStateProtocolViolation,
	Message: "wire frame length exceeds maximum allowed size",
}

// ErrInFailedTxn is returned for commands issued while a transaction is in the failed ('E') state.
var ErrInFailedTxn = &PGError{
	Code:    SQLStateInFailedTxn,
	Message: "current transaction is aborted, commands ignored until end of transaction block",
}

// MapError maps a Go/TreeDB error into a PostgreSQL PGError with the appropriate SQLSTATE.
func MapError(err error) *PGError {
	if err == nil {
		return nil
	}
	var pgErr *PGError
	if errors.As(err, &pgErr) {
		return pgErr
	}
	var stateErr *tdbsql.SQLStateError
	if errors.As(err, &stateErr) {
		return &PGError{Code: stateErr.Code, Message: stateErr.Message}
	}
	var stater interface{ SQLState() string }
	if errors.As(err, &stater) {
		return &PGError{Code: stater.SQLState(), Message: err.Error()}
	}
	if errors.Is(err, context.Canceled) {
		return &PGError{Code: SQLStateQueryCanceled, Message: "canceling statement due to user request"}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &PGError{Code: SQLStateQueryCanceled, Message: "canceling statement due to statement timeout"}
	}
	if errors.Is(err, tdbsql.ErrSyntax) {
		return &PGError{Code: SQLStateSyntaxError, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
		return &PGError{Code: SQLStateReadOnlySQLTransaction, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrNoActiveTransaction) {
		return &PGError{Code: SQLStateNoActiveSQLTransaction, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrActiveSQLTransaction) {
		return &PGError{Code: SQLStateActiveSQLTransaction, Message: err.Error()}
	}
	if errors.Is(err, collections.ErrSavepointNotFound) || errors.Is(err, tdbsql.ErrSavepointNotFound) {
		return &PGError{Code: SQLStateInvalidSavepointSpec, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrInvalidOnConflictTarget) {
		return &PGError{Code: SQLStateInvalidColumnReference, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrOnConflictSecondUpdate) {
		return &PGError{Code: SQLStateCardinalityViolation, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrCheckViolation) {
		return &PGError{Code: SQLStateCheckViolation, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrForeignKeyViolation) {
		return &PGError{Code: SQLStateForeignKeyViolation, Message: err.Error()}
	}
	if errors.Is(err, tdbsql.ErrUnsupportedSQL) ||
		errors.Is(err, tdbsql.ErrTransactionsUnsupported) ||
		errors.Is(err, collections.ErrTxnUnsupportedSchema) {
		return &PGError{Code: SQLStateFeatureNotSupported, Message: err.Error()}
	}
	if errors.Is(err, collections.ErrCommitAmbiguous) {
		return &PGError{Code: SQLStateInternalError, Message: fmt.Sprintf("commit outcome ambiguous: %v", err)}
	}
	if errors.Is(err, collections.ErrLockNotAvailable) {
		return &PGError{Code: SQLStateLockNotAvailable, Message: err.Error()}
	}
	if errors.Is(err, collections.ErrTxnConflict) {
		return &PGError{Code: SQLStateSerializationFailure, Message: err.Error()}
	}
	if errors.Is(err, collections.ErrCollectionNotFound) {
		return &PGError{Code: SQLStateUndefinedTable, Message: err.Error()}
	}
	if errors.Is(err, collections.ErrDocumentExists) ||
		errors.Is(err, collections.ErrDuplicateDocumentID) ||
		errors.Is(err, collections.ErrUniqueIndexConflict) {
		return &PGError{Code: SQLStateUniqueViolation, Message: err.Error()}
	}

	msg := err.Error()
	lower := strings.ToLower(msg)
	if strings.Contains(lower, "txn conflict") ||
		strings.Contains(lower, "transaction conflict") ||
		strings.Contains(lower, "serialization") ||
		strings.Contains(lower, "write conflict") {
		return &PGError{Code: SQLStateSerializationFailure, Message: msg}
	}
	if strings.Contains(lower, "not null") || strings.Contains(lower, "cannot be null") {
		return &PGError{Code: SQLStateNotNullViolation, Message: msg}
	}
	if strings.Contains(lower, "duplicate") || strings.Contains(lower, "already exists") || strings.Contains(lower, "unique") {
		return &PGError{Code: SQLStateUniqueViolation, Message: msg}
	}
	if strings.Contains(lower, "not found") && (strings.Contains(lower, "collection") || strings.Contains(lower, "table")) {
		return &PGError{Code: SQLStateUndefinedTable, Message: msg}
	}
	return &PGError{Code: SQLStateInternalError, Message: msg}
}

type colDesc struct {
	Name   string
	OID    uint32
	Format int16
}

func oidTypeSize(oid uint32) int16 {
	switch oid {
	case OIDBool:
		return 1
	case OIDInt2:
		return 2
	case OIDInt4, OIDFloat4:
		return 4
	case OIDInt8, OIDFloat8:
		return 8
	default:
		return -1
	}
}

func rowColTypeToOID(t collections.RowColumnType) uint32 {
	switch t {
	case collections.RowColInt64:
		return OIDInt8
	case collections.RowColUint64:
		// PostgreSQL bigint (OIDInt8) is signed 64-bit and cannot represent
		// uint64 values above math.MaxInt64. Advertise OIDText so the full
		// uint64 range encodes losslessly as ASCII decimal in text and binary.
		return OIDText
	case collections.RowColFloat64:
		return OIDFloat8
	case collections.RowColBool:
		return OIDBool
	case collections.RowColString:
		return OIDText
	case collections.RowColBytes:
		return OIDBytea
	case collections.RowColJSON:
		return OIDJSON
	default:
		return OIDText
	}
}

func arrayElementTypeToOID(elemType string) uint32 {
	switch strings.ToUpper(strings.TrimSpace(elemType)) {
	case "INT2":
		return OIDInt2Array
	case "INT4":
		return OIDInt4Array
	case "INT8":
		return OIDInt8Array
	case "OID":
		return OIDArrayOID
	case "FLOAT4":
		return OIDFloat4Array
	case "FLOAT8":
		return OIDFloat8Array
	case "NUMERIC":
		return OIDNumericArray
	case "BOOL":
		return OIDBoolArray
	case "BYTEA":
		return OIDByteaArray
	case "NAME":
		return OIDNameArray
	case "JSON":
		return OIDJSONArray
	case "JSONB":
		return OIDJSONBArray
	default:
		return OIDTextArray
	}
}

func rowColDefToOID(sc collections.RowColumnDef) uint32 {
	if sc.ArrayElementType != "" {
		return arrayElementTypeToOID(sc.ArrayElementType)
	}
	return rowColTypeToOID(sc.Type)
}

func rowColDefToParamOID(sc collections.RowColumnDef) uint32 {
	if sc.ArrayElementType != "" {
		return OIDText
	}
	return rowColTypeToParamOID(sc.Type)
}

func rowColTypeToParamOID(t collections.RowColumnType) uint32 {
	if t == collections.RowColUint64 {
		// Decode untyped text parameters against uint64 columns as numeric
		// int64 (OIDInt8) rather than OIDText so predicates like `u = $1`
		// compare numerically instead of as strings.
		return OIDInt8
	}
	return rowColTypeToOID(t)
}

func valueToOID(v any) uint32 {
	switch v.(type) {
	case int64, int, int32, uint32:
		return OIDInt8
	case float64, float32:
		return OIDFloat8
	case bool:
		return OIDBool
	case []byte:
		return OIDBytea
	case string:
		return OIDText
	default:
		return OIDText
	}
}

const (
	wireBufSize       = 32 * 1024
	maxRetainedBufCap = 1 << 20 // 1 MiB
)

type wireConn struct {
	r             *bufio.Reader
	w             *bufio.Writer
	maxFrameBytes int

	readBuf  []byte
	writeBuf []byte
	hdr      [5]byte
}

func newWireConn(rw io.ReadWriter, maxFrameBytes int) *wireConn {
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultMaxFrameBytes
	}
	return &wireConn{
		r:             bufio.NewReaderSize(rw, wireBufSize),
		w:             bufio.NewWriterSize(rw, wireBufSize),
		maxFrameBytes: maxFrameBytes,
		readBuf:       make([]byte, 0, 4096),
		writeBuf:      make([]byte, 0, 4096),
	}
}

func (wc *wireConn) ensureReadBuf(n int) []byte {
	if cap(wc.readBuf) < n {
		wc.readBuf = make([]byte, n)
	}
	return wc.readBuf[:n]
}

func (wc *wireConn) shrinkReadBufIfHuge() {
	if cap(wc.readBuf) > maxRetainedBufCap {
		wc.readBuf = make([]byte, 0, 4096)
	}
}

// nextMsgIsSync reports whether the next already-buffered client message is a
// PostgreSQL Sync ('S', length 4) without blocking on the underlying socket.
// When true during an extended-protocol Execute outside an explicit or already-
// open implicit transaction, the Execute is a single-statement autocommit DML
// and can bypass implicit MVCC transaction wrapping to hit the collection's
// native group-commit write path directly.
func (wc *wireConn) nextMsgIsSync() bool {
	if wc == nil || wc.r == nil || wc.r.Buffered() < 5 {
		return false
	}
	peek, err := wc.r.Peek(5)
	if err != nil || len(peek) < 5 {
		return false
	}
	return peek[0] == 'S' && peek[1] == 0 && peek[2] == 0 && peek[3] == 0 && peek[4] == 4
}

type startupPacket struct {
	code   uint32
	params map[string]string
	pid    int32
	secret int32
}

func (wc *wireConn) readStartupPacket() (startupPacket, error) {
	if _, err := io.ReadFull(wc.r, wc.hdr[:4]); err != nil {
		return startupPacket{}, err
	}
	length := int(int32(binary.BigEndian.Uint32(wc.hdr[:4])))
	if length < 8 {
		return startupPacket{}, &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("invalid startup packet length %d", length)}
	}
	if length > wc.maxFrameBytes {
		return startupPacket{}, ErrFrameTooLarge
	}
	payloadLen := length - 4
	buf := wc.ensureReadBuf(payloadLen)
	if _, err := io.ReadFull(wc.r, buf); err != nil {
		return startupPacket{}, err
	}
	code := binary.BigEndian.Uint32(buf[:4])
	pkt := startupPacket{code: code}
	switch code {
	case SSLRequestCode, GSSENCRequestCode:
		return pkt, nil
	case CancelRequestCode:
		if length != 16 {
			return startupPacket{}, &PGError{Code: SQLStateProtocolViolation, Message: "invalid cancel request length"}
		}
		pkt.pid = int32(binary.BigEndian.Uint32(buf[4:8]))
		pkt.secret = int32(binary.BigEndian.Uint32(buf[8:12]))
		return pkt, nil
	case ProtocolVersion30:
		params := make(map[string]string, 4)
		rest := buf[4:]
		for len(rest) > 0 {
			if rest[0] == 0 {
				break
			}
			kEnd := indexByte(rest, 0)
			if kEnd < 0 {
				return startupPacket{}, &PGError{Code: SQLStateProtocolViolation, Message: "unterminated startup parameter key"}
			}
			k := string(rest[:kEnd])
			rest = rest[kEnd+1:]
			vEnd := indexByte(rest, 0)
			if vEnd < 0 {
				return startupPacket{}, &PGError{Code: SQLStateProtocolViolation, Message: "unterminated startup parameter value"}
			}
			v := string(rest[:vEnd])
			rest = rest[vEnd+1:]
			params[k] = v
		}
		pkt.params = params
		return pkt, nil
	default:
		return startupPacket{}, &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("unsupported protocol version %d", code)}
	}
}

// readMessage reads one PG v3 frontend message into wc.readBuf.
// The returned payload slice is valid only until the next readMessage call.
func (wc *wireConn) readMessage() (byte, []byte, error) {
	wc.shrinkReadBufIfHuge()
	if _, err := io.ReadFull(wc.r, wc.hdr[:5]); err != nil {
		return 0, nil, err
	}
	msgType := wc.hdr[0]
	length := int(int32(binary.BigEndian.Uint32(wc.hdr[1:5])))
	if length < 4 {
		return 0, nil, &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("invalid message length %d for type %q", length, msgType)}
	}
	if length > wc.maxFrameBytes {
		return 0, nil, ErrFrameTooLarge
	}
	payloadLen := length - 4
	if payloadLen == 0 {
		return msgType, nil, nil
	}
	buf := wc.ensureReadBuf(payloadLen)
	if _, err := io.ReadFull(wc.r, buf); err != nil {
		return 0, nil, err
	}
	return msgType, buf, nil
}

func (wc *wireConn) flush() error {
	return wc.w.Flush()
}

func (wc *wireConn) writeRawByte(b byte) error {
	return wc.w.WriteByte(b)
}

func (wc *wireConn) writeHeader(msgType byte, bodyLen int) error {
	wc.hdr[0] = msgType
	binary.BigEndian.PutUint32(wc.hdr[1:5], uint32(bodyLen+4))
	_, err := wc.w.Write(wc.hdr[:5])
	return err
}

func (wc *wireConn) writeMsg(msgType byte, body []byte) error {
	if err := wc.writeHeader(msgType, len(body)); err != nil {
		return err
	}
	if len(body) > 0 {
		_, err := wc.w.Write(body)
		return err
	}
	return nil
}

func (wc *wireConn) writeAuthOK() error {
	var body [4]byte
	return wc.writeMsg(respAuth, body[:])
}

func (wc *wireConn) writeParamStatus(key, val string) error {
	b := wc.writeBuf[:0]
	b = append(b, key...)
	b = append(b, 0)
	b = append(b, val...)
	b = append(b, 0)
	wc.writeBuf = b
	return wc.writeMsg(respParamStatus, b)
}

func (wc *wireConn) writeBackendKeyData(pid, secret int32) error {
	var body [8]byte
	binary.BigEndian.PutUint32(body[0:4], uint32(pid))
	binary.BigEndian.PutUint32(body[4:8], uint32(secret))
	return wc.writeMsg(respBackendKeyData, body[:])
}

func (wc *wireConn) writeReadyForQuery(state byte) error {
	var body [1]byte
	body[0] = state
	return wc.writeMsg(respReadyForQuery, body[:])
}

func (wc *wireConn) writeErrorResponse(code, msg string) error {
	if len(code) != 5 {
		code = SQLStateInternalError
	}
	b := wc.writeBuf[:0]
	b = append(b, 'S')
	b = append(b, "ERROR"...)
	b = append(b, 0)
	b = append(b, 'V')
	b = append(b, "ERROR"...)
	b = append(b, 0)
	b = append(b, 'C')
	b = append(b, code...)
	b = append(b, 0)
	b = append(b, 'M')
	b = append(b, msg...)
	b = append(b, 0)
	b = append(b, 0)
	wc.writeBuf = b
	return wc.writeMsg(respError, b)
}

func (wc *wireConn) writeCommandComplete(tag string) error {
	b := wc.writeBuf[:0]
	b = append(b, tag...)
	b = append(b, 0)
	wc.writeBuf = b
	return wc.writeMsg(respCommandComplete, b)
}

func (wc *wireConn) writeCommandCompleteCount(prefix string, count int64) error {
	b := wc.writeBuf[:0]
	b = append(b, prefix...)
	b = strconv.AppendInt(b, count, 10)
	b = append(b, 0)
	wc.writeBuf = b
	return wc.writeMsg(respCommandComplete, b)
}

func (wc *wireConn) writeEmptyQueryResponse() error {
	return wc.writeHeader(respEmptyQuery, 0)
}

func (wc *wireConn) writeParseComplete() error {
	return wc.writeHeader(respParseComplete, 0)
}

func (wc *wireConn) writeBindComplete() error {
	return wc.writeHeader(respBindComplete, 0)
}

func (wc *wireConn) writeCloseComplete() error {
	return wc.writeHeader(respCloseComplete, 0)
}

func (wc *wireConn) writeNoData() error {
	return wc.writeHeader(respNoData, 0)
}

func (wc *wireConn) writePortalSuspended() error {
	return wc.writeHeader(respPortalSuspended, 0)
}

func (wc *wireConn) writeParameterDescription(oids []uint32) error {
	if len(oids) > math.MaxUint16 {
		return &PGError{
			Code:    SQLStateProgramLimitExceeded,
			Message: fmt.Sprintf("number of parameters (%d) exceeds wire protocol maximum (%d)", len(oids), math.MaxUint16),
		}
	}
	b := wc.writeBuf[:0]
	b = binary.BigEndian.AppendUint16(b, uint16(len(oids)))
	for _, oid := range oids {
		b = binary.BigEndian.AppendUint32(b, oid)
	}
	wc.writeBuf = b
	return wc.writeMsg(respParamDescription, b)
}

func (wc *wireConn) writeRowDescription(cols []colDesc) error {
	b := wc.writeBuf[:0]
	b = binary.BigEndian.AppendUint16(b, uint16(len(cols)))
	for _, col := range cols {
		b = append(b, col.Name...)
		b = append(b, 0)
		b = binary.BigEndian.AppendUint32(b, 0)                            // table OID
		b = binary.BigEndian.AppendUint16(b, 0)                            // column attr number
		b = binary.BigEndian.AppendUint32(b, col.OID)                      // type OID
		b = binary.BigEndian.AppendUint16(b, uint16(oidTypeSize(col.OID))) // type size
		b = binary.BigEndian.AppendUint32(b, 0xffffffff)                   // type modifier (-1)
		b = binary.BigEndian.AppendUint16(b, uint16(col.Format))           // format code
	}
	wc.writeBuf = b
	return wc.writeMsg(respRowDescription, b)
}

func (wc *wireConn) writeDataRow(vals []any, cols []colDesc) error {
	b := wc.writeBuf[:0]
	b = binary.BigEndian.AppendUint16(b, uint16(len(vals)))
	for i, v := range vals {
		if v == nil {
			b = binary.BigEndian.AppendUint32(b, 0xffffffff) // -1 = NULL
			continue
		}
		var oid uint32 = OIDText
		var format int16 = FormatText
		if i < len(cols) {
			oid = cols[i].OID
			format = cols[i].Format
		}
		lenPos := len(b)
		b = append(b, 0, 0, 0, 0)
		startPos := len(b)
		var err error
		b, err = appendEncodedValue(b, v, oid, format)
		if err != nil {
			wc.writeBuf = b[:0]
			return err
		}
		binary.BigEndian.PutUint32(b[lenPos:lenPos+4], uint32(len(b)-startPos))
	}
	wc.writeBuf = b
	return wc.writeMsg(respDataRow, b)
}

type valueEncodeError struct {
	err error
}

func (e valueEncodeError) Error() string { return e.err.Error() }
func (e valueEncodeError) Unwrap() error { return e.err }

const dataRowBatchFlushThreshold = 24 * 1024

// appendQueryValueDataRowFramed appends a complete framed PG wire DataRow
// message ('D' + int32 length + int16 ncols + column payloads) to b.
// On encode error, b is truncated back to its original length so no partial
// DataRow frame is left in the buffer.
func appendQueryValueDataRowFramed(b []byte, vals []query.Value, cols []colDesc) ([]byte, error) {
	frameStart := len(b)
	b = append(b, respDataRow, 0, 0, 0, 0)
	b = binary.BigEndian.AppendUint16(b, uint16(len(vals)))
	for i := range vals {
		v := &vals[i]
		switch v.Kind {
		case query.KindMissing, query.KindNull, query.KindObjectID:
			b = binary.BigEndian.AppendUint32(b, 0xffffffff) // -1 = NULL
			continue
		}
		var oid uint32 = OIDText
		var format int16 = FormatText
		if i < len(cols) {
			oid = cols[i].OID
			format = cols[i].Format
		}
		lenPos := len(b)
		b = append(b, 0, 0, 0, 0)
		startPos := len(b)
		var err error
		if format == FormatBinary {
			b, err = appendEncodedQueryValueBinary(b, *v, oid)
		} else {
			b, err = appendEncodedQueryValueText(b, *v, oid)
		}
		if err != nil {
			return b[:frameStart], valueEncodeError{err: err}
		}
		binary.BigEndian.PutUint32(b[lenPos:lenPos+4], uint32(len(b)-startPos))
	}
	binary.BigEndian.PutUint32(b[frameStart+1:frameStart+5], uint32(len(b)-frameStart-1))
	return b, nil
}

// writeQueryValueDataRow writes a PG wire DataRow directly from typed
// query.Value slices without boxing through database/sql driver.Value or any.
func (wc *wireConn) writeQueryValueDataRow(vals []query.Value, cols []colDesc) error {
	b, err := appendQueryValueDataRowFramed(wc.writeBuf[:0], vals, cols)
	if err != nil {
		wc.writeBuf = b[:0]
		return err
	}
	wc.writeBuf = b
	_, err = wc.w.Write(b)
	return err
}

func (wc *wireConn) beginDataRowBatch() {
	wc.writeBuf = wc.writeBuf[:0]
}

func (wc *wireConn) appendBatchedQueryValueDataRow(vals []query.Value, cols []colDesc) error {
	b, err := appendQueryValueDataRowFramed(wc.writeBuf, vals, cols)
	wc.writeBuf = b
	if err != nil {
		return err
	}
	if len(wc.writeBuf) >= dataRowBatchFlushThreshold {
		return wc.flushDataRowBatch()
	}
	return nil
}

func (wc *wireConn) flushDataRowBatch() error {
	if len(wc.writeBuf) == 0 {
		return nil
	}
	_, err := wc.w.Write(wc.writeBuf)
	if cap(wc.writeBuf) > maxRetainedBufCap {
		wc.writeBuf = make([]byte, 0, 4096)
	} else {
		wc.writeBuf = wc.writeBuf[:0]
	}
	return err
}

func appendEncodedQueryValueText(dst []byte, v query.Value, oid uint32) ([]byte, error) {
	switch v.Kind {
	case query.KindBool:
		if v.Bool {
			return append(dst, 't'), nil
		}
		return append(dst, 'f'), nil
	case query.KindInt64:
		return strconv.AppendInt(dst, v.I64, 10), nil
	case query.KindUint64:
		return strconv.AppendUint(dst, v.U64, 10), nil
	case query.KindFloat64:
		return strconv.AppendFloat(dst, v.F64, 'g', -1, 64), nil
	case query.KindString:
		return append(dst, v.Bytes...), nil
	case query.KindBytes:
		if oid == OIDBytea {
			dst = append(dst, '\\', 'x')
			encLen := hex.EncodedLen(len(v.Bytes))
			start := len(dst)
			if cap(dst)-start < encLen {
				grown := make([]byte, start+encLen)
				copy(grown, dst)
				dst = grown
			} else {
				dst = dst[:start+encLen]
			}
			hex.Encode(dst[start:], v.Bytes)
			return dst, nil
		}
		return append(dst, v.Bytes...), nil
	case query.KindArray:
		if oid == OIDNameArray {
			elems := make([]string, len(v.Elems))
			for i, e := range v.Elems {
				elems[i] = e.AsString()
			}
			return appendPGArrayText(dst, elems), nil
		}
		raw, err := json.Marshal(queryValueToAnyForJSON(v))
		if err != nil {
			return dst, err
		}
		return append(dst, raw...), nil
	case query.KindObject:
		raw, err := json.Marshal(queryValueToAnyForJSON(v))
		if err != nil {
			return dst, err
		}
		return append(dst, raw...), nil
	default:
		return dst, nil
	}
}

func isUnsupportedBinaryArrayOID(oid uint32) bool {
	switch oid {
	case OIDJSONArray, OIDBoolArray, OIDByteaArray, OIDInt2Array, OIDInt4Array,
		OIDTextArray, OIDInt8Array, OIDFloat4Array, OIDFloat8Array, OIDArrayOID,
		OIDNumericArray, OIDJSONBArray:
		return true
	default:
		return false
	}
}

func appendEncodedQueryValueBinary(dst []byte, v query.Value, oid uint32) ([]byte, error) {
	if isUnsupportedBinaryArrayOID(oid) {
		return dst, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("binary result format is not supported for array type OID %d", oid),
		}
	}
	switch oid {
	case OIDText, OIDVarchar, OIDJSON:
		return appendEncodedQueryValueText(dst, v, oid)
	case OIDJSONB:
		dst = append(dst, 1)
		return appendEncodedQueryValueText(dst, v, oid)
	}
	switch v.Kind {
	case query.KindInt64:
		return appendEncodedBinary(dst, v.I64, oid)
	case query.KindUint64:
		if v.U64 <= math.MaxInt64 {
			return appendEncodedBinary(dst, int64(v.U64), oid)
		}
		return appendEncodedBinary(dst, strconv.FormatUint(v.U64, 10), oid)
	case query.KindFloat64:
		return appendEncodedBinary(dst, v.F64, oid)
	case query.KindBool:
		return appendEncodedBinary(dst, v.Bool, oid)
	case query.KindBytes:
		return append(dst, v.Bytes...), nil
	case query.KindString:
		return append(dst, v.Bytes...), nil
	case query.KindArray:
		if oid == OIDNameArray {
			elems := make([]string, len(v.Elems))
			for i, e := range v.Elems {
				elems[i] = e.AsString()
			}
			return appendPGNameArrayBinary(dst, elems), nil
		}
		raw, err := json.Marshal(queryValueToAnyForJSON(v))
		if err != nil {
			return dst, err
		}
		return append(dst, raw...), nil
	case query.KindObject:
		raw, err := json.Marshal(queryValueToAnyForJSON(v))
		if err != nil {
			return dst, err
		}
		return append(dst, raw...), nil
	default:
		return dst, nil
	}
}

func queryValueToAnyForJSON(v query.Value) any {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil
	case query.KindBool:
		return v.Bool
	case query.KindInt64:
		return v.I64
	case query.KindUint64:
		return v.U64
	case query.KindFloat64:
		return v.F64
	case query.KindString:
		return v.AsString()
	case query.KindBytes:
		return v.Bytes
	case query.KindArray:
		out := make([]any, len(v.Elems))
		for i, e := range v.Elems {
			out[i] = queryValueToAnyForJSON(e)
		}
		return out
	case query.KindObject:
		m := make(map[string]any, len(v.Elems)/2)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			m[v.Elems[i].AsString()] = queryValueToAnyForJSON(v.Elems[i+1])
		}
		return m
	default:
		return nil
	}
}

func (wc *wireConn) writeCopyInResponse(overallFormat int8, colFormats []int16) error {
	b := wc.writeBuf[:0]
	b = append(b, byte(overallFormat))
	b = binary.BigEndian.AppendUint16(b, uint16(len(colFormats)))
	for _, f := range colFormats {
		b = binary.BigEndian.AppendUint16(b, uint16(f))
	}
	wc.writeBuf = b
	return wc.writeMsg(respCopyInResponse, b)
}

// appendEncodedValue appends the PG wire text or binary representation of a non-nil Go value.
func appendEncodedValue(dst []byte, v any, oid uint32, format int16) ([]byte, error) {
	if format == FormatBinary {
		return appendEncodedBinary(dst, v, oid)
	}
	return appendEncodedText(dst, v, oid)
}

func appendEncodedBinary(dst []byte, v any, oid uint32) ([]byte, error) {
	if isUnsupportedBinaryArrayOID(oid) {
		return dst, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("binary result format is not supported for array type OID %d", oid),
		}
	}
	// When the advertised column OID is a text or JSON type, PostgreSQL binary
	// format transmits UTF-8 text bytes (prefixed with version 1 for JSONB),
	// matching the advertised OID even if the Go runtime value is numeric/bool.
	switch oid {
	case OIDText, OIDVarchar, OIDJSON:
		return appendEncodedText(dst, v, oid)
	case OIDJSONB:
		dst = append(dst, 1) // jsonb binary format version 1
		return appendEncodedText(dst, v, oid)
	case OIDNameArray:
		if elems, ok := decodeStringArrayValue(v); ok {
			return appendPGNameArrayBinary(dst, elems), nil
		}
		return dst, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("binary result format is not supported for array type OID %d", oid),
		}
	}
	switch x := v.(type) {
	case int64:
		switch oid {
		case OIDInt4:
			return binary.BigEndian.AppendUint32(dst, uint32(int32(x))), nil
		case OIDInt2:
			return binary.BigEndian.AppendUint16(dst, uint16(int16(x))), nil
		case OIDFloat8:
			return binary.BigEndian.AppendUint64(dst, math.Float64bits(float64(x))), nil
		case OIDFloat4:
			return binary.BigEndian.AppendUint32(dst, math.Float32bits(float32(x))), nil
		default:
			return binary.BigEndian.AppendUint64(dst, uint64(x)), nil
		}
	case int:
		return appendEncodedBinary(dst, int64(x), oid)
	case int32:
		return appendEncodedBinary(dst, int64(x), oid)
	case float64:
		if oid == OIDFloat4 {
			return binary.BigEndian.AppendUint32(dst, math.Float32bits(float32(x))), nil
		}
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(x)), nil
	case float32:
		if oid == OIDFloat4 {
			return binary.BigEndian.AppendUint32(dst, math.Float32bits(x)), nil
		}
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(float64(x))), nil
	case bool:
		if x {
			return append(dst, 1), nil
		}
		return append(dst, 0), nil
	case []byte:
		return append(dst, x...), nil
	case string:
		return append(dst, x...), nil
	default:
		return append(dst, fmt.Sprint(x)...), nil
	}
}

func appendEncodedText(dst []byte, v any, oid uint32) ([]byte, error) {
	if oid == OIDNameArray {
		if elems, ok := decodeStringArrayValue(v); ok {
			return appendPGArrayText(dst, elems), nil
		}
	}
	switch x := v.(type) {
	case int64:
		return strconv.AppendInt(dst, x, 10), nil
	case int:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int32:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case float64:
		return strconv.AppendFloat(dst, x, 'g', -1, 64), nil
	case float32:
		return strconv.AppendFloat(dst, float64(x), 'g', -1, 32), nil
	case bool:
		if x {
			return append(dst, 't'), nil
		}
		return append(dst, 'f'), nil
	case []byte:
		if oid == OIDBytea || oid == 0 {
			dst = append(dst, '\\', 'x')
			encLen := hex.EncodedLen(len(x))
			start := len(dst)
			if cap(dst)-start < encLen {
				grown := make([]byte, start+encLen)
				copy(grown, dst)
				dst = grown
			} else {
				dst = dst[:start+encLen]
			}
			hex.Encode(dst[start:], x)
			return dst, nil
		}
		return append(dst, x...), nil
	case string:
		return append(dst, x...), nil
	default:
		return append(dst, fmt.Sprint(x)...), nil
	}
}

func decodeStringArrayValue(v any) ([]string, bool) {
	switch x := v.(type) {
	case []string:
		return x, true
	case []byte:
		var elems []string
		if err := json.Unmarshal(x, &elems); err == nil {
			return elems, true
		}
	case string:
		var elems []string
		if err := json.Unmarshal([]byte(x), &elems); err == nil {
			return elems, true
		}
	}
	return nil, false
}

func pgArrayElemNeedsQuotes(s string) bool {
	if s == "" || strings.EqualFold(s, "NULL") {
		return true
	}
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '{', '}', ',', '"', '\\', ' ', '\t', '\n', '\r':
			return true
		}
	}
	return false
}

func appendPGArrayText(dst []byte, elems []string) []byte {
	dst = append(dst, '{')
	for i, e := range elems {
		if i > 0 {
			dst = append(dst, ',')
		}
		if pgArrayElemNeedsQuotes(e) {
			dst = append(dst, '"')
			for j := 0; j < len(e); j++ {
				if e[j] == '"' || e[j] == '\\' {
					dst = append(dst, '\\')
				}
				dst = append(dst, e[j])
			}
			dst = append(dst, '"')
		} else {
			dst = append(dst, e...)
		}
	}
	dst = append(dst, '}')
	return dst
}

func appendPGNameArrayBinary(dst []byte, elems []string) []byte {
	if len(elems) == 0 {
		dst = binary.BigEndian.AppendUint32(dst, 0)       // ndim = 0
		dst = binary.BigEndian.AppendUint32(dst, 0)       // has_null = 0
		dst = binary.BigEndian.AppendUint32(dst, OIDName) // element OID = name (19)
		return dst
	}
	dst = binary.BigEndian.AppendUint32(dst, 1)                  // ndim = 1
	dst = binary.BigEndian.AppendUint32(dst, 0)                  // has_null = 0
	dst = binary.BigEndian.AppendUint32(dst, OIDName)            // element OID = name (19)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(elems))) // dim length
	dst = binary.BigEndian.AppendUint32(dst, 1)                  // lower bound = 1
	for _, e := range elems {
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(e)))
		dst = append(dst, e...)
	}
	return dst
}

// decodeParam decodes a PG Bind parameter value according to its OID and format code.
// Returned []byte slices are always copied away from the reusable read buffer.
func decodeParam(data []byte, isNull bool, oid uint32, format int16) (any, error) {
	if isNull {
		return nil, nil
	}
	if format == FormatBinary {
		return decodeParamBinary(data, oid)
	}
	return decodeParamText(data, oid)
}

func decodeParamBinary(data []byte, oid uint32) (any, error) {
	switch oid {
	case OIDInt8:
		if len(data) != 8 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int8 length %d", len(data))}
		}
		return int64(binary.BigEndian.Uint64(data)), nil
	case OIDInt4:
		if len(data) != 4 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int4 length %d", len(data))}
		}
		return int64(int32(binary.BigEndian.Uint32(data))), nil
	case OIDInt2:
		if len(data) != 2 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int2 length %d", len(data))}
		}
		return int64(int16(binary.BigEndian.Uint16(data))), nil
	case OIDFloat8:
		if len(data) != 8 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary float8 length %d", len(data))}
		}
		return math.Float64frombits(binary.BigEndian.Uint64(data)), nil
	case OIDFloat4:
		if len(data) != 4 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary float4 length %d", len(data))}
		}
		return float64(math.Float32frombits(binary.BigEndian.Uint32(data))), nil
	case OIDBool:
		if len(data) != 1 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary bool length %d", len(data))}
		}
		return data[0] != 0, nil
	case OIDBytea:
		cp := make([]byte, len(data))
		copy(cp, data)
		return cp, nil
	case OIDJSONB:
		if len(data) > 0 && data[0] == 1 {
			return string(data[1:]), nil
		}
		return string(data), nil
	case OIDText, OIDVarchar, OIDJSON:
		return string(data), nil
	default:
		// Unspecified OID in binary format: preserve raw bytes copy.
		cp := make([]byte, len(data))
		copy(cp, data)
		return cp, nil
	}
}

var emptyNonNilBytes = []byte{}

// decodeParamValue decodes a PG Bind parameter directly into a typed
// tdbsql.ParamValue without boxing into any. Any string or bytea payload bytes
// are copied into arena (away from the reusable wire read buffer) and the
// updated arena slice is returned.
func decodeParamValue(data []byte, isNull bool, oid uint32, format int16, arena []byte) (tdbsql.ParamValue, []byte, error) {
	if isNull {
		return tdbsql.ParamValue{Val: query.NullValue()}, arena, nil
	}
	if format == FormatBinary {
		return decodeParamValueBinary(data, oid, arena)
	}
	return decodeParamValueText(data, oid, arena)
}

func appendArenaCopy(arena, src []byte) ([]byte, []byte) {
	if len(src) == 0 {
		return arena, nil
	}
	start := len(arena)
	arena = append(arena, src...)
	return arena, arena[start:len(arena):len(arena)]
}

func decodeParamValueBinary(data []byte, oid uint32, arena []byte) (tdbsql.ParamValue, []byte, error) {
	switch oid {
	case OIDInt8:
		if len(data) != 8 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int8 length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(int64(binary.BigEndian.Uint64(data)))}, arena, nil
	case OIDInt4:
		if len(data) != 4 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int4 length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(int64(int32(binary.BigEndian.Uint32(data))))}, arena, nil
	case OIDInt2:
		if len(data) != 2 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary int2 length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(int64(int16(binary.BigEndian.Uint16(data))))}, arena, nil
	case OIDFloat8:
		if len(data) != 8 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary float8 length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.Float64Value(math.Float64frombits(binary.BigEndian.Uint64(data)))}, arena, nil
	case OIDFloat4:
		if len(data) != 4 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary float4 length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.Float64Value(float64(math.Float32frombits(binary.BigEndian.Uint32(data))))}, arena, nil
	case OIDBool:
		if len(data) != 1 {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("invalid binary bool length %d", len(data))}
		}
		return tdbsql.ParamValue{Val: query.BoolValue(data[0] != 0)}, arena, nil
	case OIDBytea:
		if len(data) == 0 {
			return tdbsql.ParamValue{Val: query.BytesValue(emptyNonNilBytes)}, arena, nil
		}
		var cp []byte
		arena, cp = appendArenaCopy(arena, data)
		return tdbsql.ParamValue{Val: query.BytesValue(cp)}, arena, nil
	case OIDJSONB:
		if len(data) > 0 && data[0] == 1 {
			data = data[1:]
		}
		var cp []byte
		arena, cp = appendArenaCopy(arena, data)
		return tdbsql.ParamValue{Val: query.StringBytesValue(cp)}, arena, nil
	case OIDText, OIDVarchar, OIDJSON:
		var cp []byte
		arena, cp = appendArenaCopy(arena, data)
		return tdbsql.ParamValue{Val: query.StringBytesValue(cp)}, arena, nil
	default:
		if len(data) == 0 {
			return tdbsql.ParamValue{Val: query.BytesValue(emptyNonNilBytes)}, arena, nil
		}
		var cp []byte
		arena, cp = appendArenaCopy(arena, data)
		return tdbsql.ParamValue{Val: query.BytesValue(cp)}, arena, nil
	}
}

func decodeParamValueText(data []byte, oid uint32, arena []byte) (tdbsql.ParamValue, []byte, error) {
	switch oid {
	case OIDInt2:
		if v, ok := parseIntBytes(data, 16); ok {
			return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 16)
		if err != nil {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type smallint: %q", s)}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
	case OIDInt4:
		if v, ok := parseIntBytes(data, 32); ok {
			return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 32)
		if err != nil {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type integer: %q", s)}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
	case OIDInt8:
		if v, ok := parseIntBytes(data, 64); ok {
			return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type bigint: %q", s)}
		}
		return tdbsql.ParamValue{Val: query.Int64Value(v)}, arena, nil
	case OIDFloat8, OIDFloat4:
		s := string(data)
		v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type double precision: %q", s)}
		}
		return tdbsql.ParamValue{Val: query.Float64Value(v)}, arena, nil
	case OIDBool:
		if b, ok := parsePGBoolBytes(data); ok {
			return tdbsql.ParamValue{Val: query.BoolValue(b)}, arena, nil
		}
		s := string(data)
		b, ok := parsePGBool(s)
		if !ok {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type boolean: %q", s)}
		}
		return tdbsql.ParamValue{Val: query.BoolValue(b)}, arena, nil
	case OIDBytea:
		var out []byte
		var err error
		arena, out, err = decodePGByteaTextInto(arena, data)
		if err != nil {
			return tdbsql.ParamValue{}, arena, &PGError{Code: SQLStateInvalidTextRepr, Message: err.Error()}
		}
		if len(out) == 0 {
			out = emptyNonNilBytes
		}
		return tdbsql.ParamValue{Val: query.BytesValue(out)}, arena, nil
	default:
		var cp []byte
		arena, cp = appendArenaCopy(arena, data)
		return tdbsql.ParamValue{Val: query.StringBytesValue(cp)}, arena, nil
	}
}

func decodeParamText(data []byte, oid uint32) (any, error) {
	switch oid {
	case OIDInt2:
		if v, ok := parseIntBytes(data, 16); ok {
			return v, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 16)
		if err != nil {
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type smallint: %q", s)}
		}
		return v, nil
	case OIDInt4:
		if v, ok := parseIntBytes(data, 32); ok {
			return v, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 32)
		if err != nil {
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type integer: %q", s)}
		}
		return v, nil
	case OIDInt8:
		if v, ok := parseIntBytes(data, 64); ok {
			return v, nil
		}
		s := string(data)
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type bigint: %q", s)}
		}
		return v, nil
	case OIDFloat8, OIDFloat4:
		s := string(data)
		v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type double precision: %q", s)}
		}
		return v, nil
	case OIDBool:
		if b, ok := parsePGBoolBytes(data); ok {
			return b, nil
		}
		s := string(data)
		b, ok := parsePGBool(s)
		if !ok {
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("invalid input syntax for type boolean: %q", s)}
		}
		return b, nil
	case OIDBytea:
		b, err := decodePGByteaText(data)
		if err != nil {
			return nil, &PGError{Code: SQLStateInvalidTextRepr, Message: err.Error()}
		}
		return b, nil
	default:
		return string(data), nil
	}
}

func isASCIISpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}

func trimASCIISpaceBytes(data []byte) []byte {
	start := 0
	for start < len(data) && isASCIISpace(data[start]) {
		start++
	}
	end := len(data)
	for end > start && isASCIISpace(data[end-1]) {
		end--
	}
	return data[start:end]
}

// parseIntBytes parses a base-10 signed integer from ASCII bytes with zero
// allocations. Returns ok=false on invalid syntax, overflow, or non-ASCII
// whitespace so callers can fall back to strconv.ParseInt for exact error
// formatting.
func parseIntBytes(data []byte, bitSize int) (int64, bool) {
	b := trimASCIISpaceBytes(data)
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	switch b[0] {
	case '-':
		neg = true
		b = b[1:]
	case '+':
		b = b[1:]
	}
	if len(b) == 0 {
		return 0, false
	}
	var maxMag uint64
	switch bitSize {
	case 16:
		if neg {
			maxMag = 1 << 15
		} else {
			maxMag = math.MaxInt16
		}
	case 32:
		if neg {
			maxMag = 1 << 31
		} else {
			maxMag = math.MaxInt32
		}
	case 64:
		if neg {
			maxMag = 1 << 63
		} else {
			maxMag = math.MaxInt64
		}
	default:
		return 0, false
	}
	cutoff := maxMag / 10
	var acc uint64
	for _, ch := range b {
		if ch < '0' || ch > '9' {
			return 0, false
		}
		d := uint64(ch - '0')
		if acc > cutoff {
			return 0, false
		}
		acc *= 10
		if acc > maxMag-d {
			return 0, false
		}
		acc += d
	}
	if neg {
		if acc == 1<<63 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func parsePGBoolBytes(data []byte) (bool, bool) {
	b := trimASCIISpaceBytes(data)
	switch len(b) {
	case 1:
		switch b[0] | 0x20 {
		case 't', 'y':
			return true, true
		case 'f', 'n':
			return false, true
		}
		if b[0] == '1' {
			return true, true
		}
		if b[0] == '0' {
			return false, true
		}
	case 2:
		if (b[0]|0x20) == 'o' && (b[1]|0x20) == 'n' {
			return true, true
		}
		if (b[0]|0x20) == 'n' && (b[1]|0x20) == 'o' {
			return false, true
		}
	case 3:
		if (b[0]|0x20) == 'y' && (b[1]|0x20) == 'e' && (b[2]|0x20) == 's' {
			return true, true
		}
		if (b[0]|0x20) == 'o' && (b[1]|0x20) == 'f' && (b[2]|0x20) == 'f' {
			return false, true
		}
	case 4:
		if (b[0]|0x20) == 't' && (b[1]|0x20) == 'r' && (b[2]|0x20) == 'u' && (b[3]|0x20) == 'e' {
			return true, true
		}
	case 5:
		if (b[0]|0x20) == 'f' && (b[1]|0x20) == 'a' && (b[2]|0x20) == 'l' && (b[3]|0x20) == 's' && (b[4]|0x20) == 'e' {
			return false, true
		}
	}
	return false, false
}

func parsePGBool(s string) (bool, bool) {
	return query.ParsePGBool(s)
}

// decodePGByteaTextInto decodes PostgreSQL bytea text input directly into dst.
func decodePGByteaTextInto(dst, data []byte) ([]byte, []byte, error) {
	start := len(dst)
	if len(data) >= 2 && data[0] == '\\' && (data[1] == 'x' || data[1] == 'X') {
		hexPart := data[2:]
		if len(hexPart)%2 != 0 {
			return dst, nil, fmt.Errorf("invalid hexadecimal data: odd number of digits")
		}
		decLen := hex.DecodedLen(len(hexPart))
		if cap(dst)-start < decLen {
			grown := make([]byte, start+decLen)
			copy(grown, dst)
			dst = grown
		} else {
			dst = dst[:start+decLen]
		}
		if _, err := hex.Decode(dst[start:], hexPart); err != nil {
			return dst[:start], nil, fmt.Errorf("invalid hexadecimal data: %w", err)
		}
		return dst, dst[start:len(dst):len(dst)], nil
	}
	for i := 0; i < len(data); i++ {
		if data[i] != '\\' {
			dst = append(dst, data[i])
			continue
		}
		if i+1 >= len(data) {
			return dst[:start], nil, fmt.Errorf("invalid bytea escape sequence at end of input")
		}
		if data[i+1] == '\\' {
			dst = append(dst, '\\')
			i++
			continue
		}
		if i+3 < len(data) && isOctal(data[i+1]) && isOctal(data[i+2]) && isOctal(data[i+3]) {
			v := (data[i+1]-'0')*64 + (data[i+2]-'0')*8 + (data[i+3] - '0')
			dst = append(dst, v)
			i += 3
			continue
		}
		dst = append(dst, data[i])
	}
	return dst, dst[start:len(dst):len(dst)], nil
}

// decodePGByteaText decodes PostgreSQL bytea text input (hex `\x...` or escape/plain format).
func decodePGByteaText(data []byte) ([]byte, error) {
	if len(data) >= 2 && data[0] == '\\' && (data[1] == 'x' || data[1] == 'X') {
		hexPart := data[2:]
		if len(hexPart)%2 != 0 {
			return nil, fmt.Errorf("invalid hexadecimal data: odd number of digits")
		}
		out := make([]byte, hex.DecodedLen(len(hexPart)))
		if _, err := hex.Decode(out, hexPart); err != nil {
			return nil, fmt.Errorf("invalid hexadecimal data: %w", err)
		}
		return out, nil
	}
	// Escape format or raw literal.
	out := make([]byte, 0, len(data))
	for i := 0; i < len(data); i++ {
		if data[i] != '\\' {
			out = append(out, data[i])
			continue
		}
		if i+1 >= len(data) {
			return nil, fmt.Errorf("invalid bytea escape sequence at end of input")
		}
		if data[i+1] == '\\' {
			out = append(out, '\\')
			i++
			continue
		}
		if i+3 < len(data) && isOctal(data[i+1]) && isOctal(data[i+2]) && isOctal(data[i+3]) {
			v := (data[i+1]-'0')*64 + (data[i+2]-'0')*8 + (data[i+3] - '0')
			out = append(out, v)
			i += 3
			continue
		}
		out = append(out, data[i])
	}
	return out, nil
}

func isOctal(b byte) bool {
	return b >= '0' && b <= '7'
}

func indexByte(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
}

// readCStringBytes extracts a NUL-terminated byte slice from payload starting
// at off without allocating a string copy. The returned slice aliases payload.
func readCStringBytes(payload []byte, off int) ([]byte, int, error) {
	if off > len(payload) {
		return nil, off, &PGError{Code: SQLStateProtocolViolation, Message: "unexpected end of message"}
	}
	idx := indexByte(payload[off:], 0)
	if idx < 0 {
		return nil, off, &PGError{Code: SQLStateProtocolViolation, Message: "unterminated string in message"}
	}
	return payload[off : off+idx], off + idx + 1, nil
}

// readCString extracts a NUL-terminated string from payload starting at off.
func readCString(payload []byte, off int) (string, int, error) {
	b, next, err := readCStringBytes(payload, off)
	if err != nil {
		return "", off, err
	}
	if len(b) == 0 {
		return "", next, nil
	}
	return string(b), next, nil
}
