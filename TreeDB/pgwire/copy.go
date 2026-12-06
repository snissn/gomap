package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	copyBatchSize         = 2000
	copyAtomicBufferLimit = 4000
)

var pgCopyBinarySignature = []byte("PGCOPY\n\xff\r\n\x00")

type copySpec struct {
	table   string
	columns []string
	binary  bool
}

func isCopyStatement(sqlStr string) bool {
	s := strings.TrimSpace(sqlStr)
	if len(s) < 4 {
		return false
	}
	if !strings.EqualFold(s[:4], "COPY") {
		return false
	}
	if len(s) == 4 {
		return true
	}
	c := s[4]
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

// parseCopyStatement parses:
//
//	COPY table [(col1, col2, ...)] FROM STDIN [WITH] [(FORMAT binary|text)]
//	COPY table [(col1, col2, ...)] FROM STDIN [BINARY]
//
// Fails closed with 0A000 on COPY ... TO STDOUT or FORMAT csv.
func parseCopyStatement(sqlStr string) (*copySpec, error) {
	lex := tdbsql.NewLexer(sqlStr)
	var toks []tdbsql.Token
	for {
		tok := lex.Next()
		if tok.Kind == tdbsql.TokError {
			return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("COPY syntax error near %q", tok.Raw)}
		}
		if tok.Kind == tdbsql.TokEOF {
			break
		}
		if tok.Kind == tdbsql.TokSemicolon {
			break
		}
		toks = append(toks, tok)
	}
	pos := 0
	if pos >= len(toks) || !strings.EqualFold(toks[pos].Raw, "COPY") {
		return nil, &PGError{Code: SQLStateSyntaxError, Message: "expected COPY"}
	}
	pos++
	if pos >= len(toks) {
		return nil, &PGError{Code: SQLStateSyntaxError, Message: "COPY missing table name"}
	}
	tableName, ok := tokenIdent(toks[pos])
	if !ok {
		return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("COPY invalid table name %q", toks[pos].Raw)}
	}
	pos++

	spec := &copySpec{table: tableName}

	// Optional column list: (c1, c2, ...)
	if pos < len(toks) && toks[pos].Kind == tdbsql.TokLParen {
		pos++
		for pos < len(toks) {
			col, ok := tokenIdent(toks[pos])
			if !ok {
				return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("COPY invalid column name %q", toks[pos].Raw)}
			}
			spec.columns = append(spec.columns, col)
			pos++
			if pos < len(toks) && toks[pos].Kind == tdbsql.TokComma {
				pos++
				continue
			}
			break
		}
		if pos >= len(toks) || toks[pos].Kind != tdbsql.TokRParen {
			return nil, &PGError{Code: SQLStateSyntaxError, Message: "COPY column list missing closing ')'"}
		}
		pos++
	}

	if pos >= len(toks) {
		return nil, &PGError{Code: SQLStateSyntaxError, Message: "COPY expected FROM"}
	}
	if strings.EqualFold(toks[pos].Raw, "TO") {
		return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY TO is not supported"}
	}
	if !strings.EqualFold(toks[pos].Raw, "FROM") {
		return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("COPY expected FROM, got %q", toks[pos].Raw)}
	}
	pos++
	if pos >= len(toks) || !strings.EqualFold(toks[pos].Raw, "STDIN") {
		return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: "only COPY ... FROM STDIN is supported"}
	}
	pos++

	// Optional WITH
	if pos < len(toks) && strings.EqualFold(toks[pos].Raw, "WITH") {
		pos++
	}

	// Options: either parenthesized `(FORMAT binary)` or legacy `BINARY` / `CSV`
	if pos < len(toks) && toks[pos].Kind == tdbsql.TokLParen {
		pos++
		for pos < len(toks) && toks[pos].Kind != tdbsql.TokRParen {
			optName := strings.ToUpper(unquoteToken(toks[pos].Raw))
			pos++
			switch optName {
			case "FORMAT":
				if pos >= len(toks) {
					return nil, &PGError{Code: SQLStateSyntaxError, Message: "COPY FORMAT option missing value"}
				}
				fmtVal := strings.ToLower(unquoteToken(toks[pos].Raw))
				pos++
				switch fmtVal {
				case "binary":
					spec.binary = true
				case "text":
					spec.binary = false
				case "csv":
					return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY FORMAT csv is not supported"}
				default:
					return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("COPY format %q not recognized", fmtVal)}
				}
			default:
				return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: fmt.Sprintf("COPY option %q is not supported", optName)}
			}
			if pos < len(toks) && toks[pos].Kind == tdbsql.TokComma {
				pos++
			}
		}
		if pos >= len(toks) || toks[pos].Kind != tdbsql.TokRParen {
			return nil, &PGError{Code: SQLStateSyntaxError, Message: "COPY options missing closing ')'"}
		}
		pos++
	} else {
		for pos < len(toks) {
			word := strings.ToUpper(unquoteToken(toks[pos].Raw))
			pos++
			switch word {
			case "BINARY":
				spec.binary = true
			case "CSV":
				return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY FORMAT csv is not supported"}
			default:
				return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: fmt.Sprintf("COPY option %q is not supported", word)}
			}
		}
	}

	if pos < len(toks) {
		return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("unexpected token %q in COPY", toks[pos].Raw)}
	}
	return spec, nil
}

func tokenIdent(tok tdbsql.Token) (string, bool) {
	if tok.Kind == tdbsql.TokQuotedIdent {
		return unquoteToken(tok.Raw), true
	}
	if tok.Kind == tdbsql.TokIdent || (tok.Raw != "" && isWordStart(tok.Raw[0])) {
		return tok.Raw, true
	}
	return "", false
}

func unquoteToken(s string) string {
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		q := s[0]
		inner := s[1 : len(s)-1]
		if q == '"' {
			return strings.ReplaceAll(inner, `""`, `"`)
		}
		return strings.ReplaceAll(inner, `''`, `'`)
	}
	return s
}

func isWordStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_'
}

func (c *connHandler) handleCopy(ctx context.Context, sqlStr string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if c.tx != nil || c.txState == 'T' {
		return 0, fmt.Errorf("COPY inside an explicit transaction: %w", tdbsql.ErrTransactionsUnsupported)
	}
	if c.srv.mgr == nil {
		return 0, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY requires a CollectionManager"}
	}
	spec, err := parseCopyStatement(sqlStr)
	if err != nil {
		return 0, err
	}
	col, err := c.srv.mgr.OpenCollection(spec.table)
	if err != nil {
		return 0, MapError(err)
	}
	meta := col.Meta()
	schema := meta.Options.RowSchema

	if schema != nil {
		return c.handleCopyRowSchema(ctx, col, schema, spec)
	}
	return c.handleCopyDocument(ctx, col, spec)
}

type rowCopyMapping struct {
	schema          *collections.RowSchema
	copyToSchemaIdx []int
	pkSchemaIdx     int
	idSchemaIdx     int
	copyIDIdx       int // index in COPY columns for undeclared _id, or -1
}

func buildRowCopyMapping(table string, schema *collections.RowSchema, explicitCols []string) (*rowCopyMapping, error) {
	numSchema := len(schema.Columns)
	byName := make(map[string]int, numSchema)
	pkIdx := -1
	for i, sc := range schema.Columns {
		byName[sc.Name] = i
		if sc.PrimaryKey {
			pkIdx = i
		}
	}
	idSchemaIdx := -1
	if idx, ok := byName["_id"]; ok {
		idSchemaIdx = idx
	}

	m := &rowCopyMapping{
		schema:      schema,
		pkSchemaIdx: pkIdx,
		idSchemaIdx: idSchemaIdx,
		copyIDIdx:   -1,
	}

	if len(explicitCols) == 0 {
		m.copyToSchemaIdx = make([]int, numSchema)
		for i := range schema.Columns {
			m.copyToSchemaIdx[i] = i
		}
		return m, nil
	}

	seen := make(map[string]struct{}, len(explicitCols))
	provided := make([]bool, numSchema)
	m.copyToSchemaIdx = make([]int, len(explicitCols))
	for ci, name := range explicitCols {
		if _, dup := seen[name]; dup {
			return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("duplicate column %q in COPY", name)}
		}
		seen[name] = struct{}{}
		if si, ok := byName[name]; ok {
			m.copyToSchemaIdx[ci] = si
			provided[si] = true
		} else if name == "_id" && idSchemaIdx < 0 {
			m.copyToSchemaIdx[ci] = -1
			m.copyIDIdx = ci
		} else {
			return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("unknown column %q for table %q", name, table)}
		}
	}
	for si, sc := range schema.Columns {
		if !provided[si] && !sc.Nullable {
			return nil, &PGError{Code: SQLStateNotNullViolation, Message: fmt.Sprintf("missing required NOT NULL column %q in COPY into %q", sc.Name, table)}
		}
	}
	return m, nil
}

func (c *connHandler) handleCopyRowSchema(ctx context.Context, col *collections.Collection, schema *collections.RowSchema, spec *copySpec) (int64, error) {
	mapping, err := buildRowCopyMapping(spec.table, schema, spec.columns)
	if err != nil {
		return 0, err
	}
	numCols := len(mapping.copyToSchemaIdx)
	colFormats := make([]int16, numCols)
	var overallFormat int8
	if spec.binary {
		overallFormat = 1
		for i := range colFormats {
			colFormats[i] = FormatBinary
		}
	}

	if err := c.wc.writeCopyInResponse(overallFormat, colFormats); err != nil {
		return 0, err
	}
	if err := c.wc.flush(); err != nil {
		return 0, err
	}

	stream, stopCancel := newCopyDataReader(ctx, c.wc, c.nc)
	defer stopCancel()
	ids := make([][]byte, 0, copyBatchSize)
	rows := make([][]collections.RowValue, 0, copyBatchSize)
	var committedIDs [][]byte
	committed := false
	defer func() {
		if !committed && len(committedIDs) > 0 {
			rollbackCopyIDs(col, committedIDs)
		}
	}()
	var totalRows int64

	flushChunk := func(n int) error {
		if n > len(rows) {
			n = len(rows)
		}
		if n == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		for start := 0; start < n; start += copyBatchSize {
			end := start + copyBatchSize
			if end > n {
				end = n
			}
			if _, err := col.InsertRowBatch(ids[start:end], rows[start:end]); err != nil {
				return MapError(err)
			}
			committedIDs = append(committedIDs, ids[start:end]...)
			totalRows += int64(end - start)
		}
		rem := len(rows) - n
		copy(ids[:rem], ids[n:])
		clear(ids[rem:])
		ids = ids[:rem]
		copy(rows[:rem], rows[n:])
		clear(rows[rem:])
		rows = rows[:rem]
		return nil
	}

	var parseErr error
	if spec.binary {
		parseErr = readCopyBinaryRows(stream, mapping, func(id []byte, vals []collections.RowValue) error {
			ids = append(ids, id)
			rows = append(rows, vals)
			if len(rows) >= copyAtomicBufferLimit {
				return flushChunk(copyBatchSize)
			}
			return nil
		})
	} else {
		parseErr = readCopyTextRows(stream, mapping, func(id []byte, vals []collections.RowValue) error {
			ids = append(ids, id)
			rows = append(rows, vals)
			if len(rows) >= copyAtomicBufferLimit {
				return flushChunk(copyBatchSize)
			}
			return nil
		})
	}

	if parseErr != nil {
		// Drain any remaining CopyData frames until CopyDone/CopyFail so the protocol stays in sync,
		// unless COPY was canceled (the producer may be stalled and never send CopyDone).
		if !stream.canceled && ctx.Err() == nil {
			if drainErr := stream.drainToEnd(); drainErr != nil {
				return 0, drainErr
			}
		}
		return 0, parseErr
	}
	// Ensure we consumed CopyDone cleanly.
	if err := stream.waitDone(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := flushChunk(len(rows)); err != nil {
		return 0, err
	}
	committed = true
	return totalRows, nil
}

func (c *connHandler) handleCopyDocument(ctx context.Context, col *collections.Collection, spec *copySpec) (int64, error) {
	if len(spec.columns) == 0 {
		return 0, &PGError{Code: SQLStateSyntaxError, Message: "COPY into document table requires an explicit column list"}
	}
	if spec.binary {
		return 0, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY BINARY requires a typed row-schema table"}
	}
	numCols := len(spec.columns)
	colFormats := make([]int16, numCols)
	if err := c.wc.writeCopyInResponse(0, colFormats); err != nil {
		return 0, err
	}
	if err := c.wc.flush(); err != nil {
		return 0, err
	}

	format := col.StorageLayoutSummary().DocumentFormat
	idColIdx := -1
	for i, name := range spec.columns {
		if name == "_id" {
			idColIdx = i
			break
		}
	}

	stream, stopCancel := newCopyDataReader(ctx, c.wc, c.nc)
	defer stopCancel()
	ids := make([][]byte, 0, copyBatchSize)
	docs := make([][]byte, 0, copyBatchSize)
	var committedIDs [][]byte
	committed := false
	defer func() {
		if !committed && len(committedIDs) > 0 {
			rollbackCopyIDs(col, committedIDs)
		}
	}()
	var totalRows int64

	flushChunk := func(n int) error {
		if n > len(docs) {
			n = len(docs)
		}
		if n == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		for start := 0; start < n; start += copyBatchSize {
			end := start + copyBatchSize
			if end > n {
				end = n
			}
			var insertedIDs [][]byte
			var err error
			if format == collections.DocumentFormatTemplateV1 {
				var enc collections.TemplateV1Encoder
				encoded := make([][]byte, end-start)
				for i, rawJSON := range docs[start:end] {
					b, encErr := enc.EncodeDocumentJSON(rawJSON)
					if encErr != nil {
						return MapError(encErr)
					}
					encoded[i] = b
				}
				insertedIDs, err = col.InsertBatchWithTemplateV1Encoder(ids[start:end], encoded, &enc)
			} else {
				insertedIDs, err = col.InsertBatch(ids[start:end], docs[start:end])
			}
			if err != nil {
				return MapError(err)
			}
			committedIDs = append(committedIDs, insertedIDs...)
			totalRows += int64(end - start)
		}
		rem := len(docs) - n
		copy(ids[:rem], ids[n:])
		clear(ids[rem:])
		ids = ids[:rem]
		copy(docs[:rem], docs[n:])
		clear(docs[rem:])
		docs = docs[:rem]
		return nil
	}

	parseErr := readCopyTextLines(stream, func(fields []copyTextField) error {
		if len(fields) != numCols {
			return &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("COPY expected %d columns, got %d", numCols, len(fields))}
		}
		var id []byte
		docMap := make(map[string]any, numCols)
		for i, f := range fields {
			if i == idColIdx {
				if f.isNull {
					return &PGError{Code: SQLStateNotNullViolation, Message: "_id cannot be NULL"}
				}
				id = append([]byte(nil), f.data...)
				continue
			}
			if f.isNull {
				docMap[spec.columns[i]] = nil
			} else {
				docMap[spec.columns[i]] = string(f.data)
			}
		}
		var raw []byte
		var err error
		if format == collections.DocumentFormatBSON {
			if len(id) > 0 {
				docMap["_id"] = string(id)
			}
			raw, err = bson.Marshal(docMap)
		} else {
			raw, err = json.Marshal(docMap)
		}
		if err != nil {
			return MapError(err)
		}
		ids = append(ids, id)
		docs = append(docs, raw)
		if len(docs) >= copyAtomicBufferLimit {
			return flushChunk(copyBatchSize)
		}
		return nil
	})

	if parseErr != nil {
		if !stream.canceled && ctx.Err() == nil {
			if drainErr := stream.drainToEnd(); drainErr != nil {
				return 0, drainErr
			}
		}
		return 0, parseErr
	}
	if err := stream.waitDone(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := flushChunk(len(docs)); err != nil {
		return 0, err
	}
	committed = true
	return totalRows, nil
}

func rollbackCopyIDs(col *collections.Collection, committedIDs [][]byte) {
	for start := 0; start < len(committedIDs); start += copyBatchSize {
		end := start + copyBatchSize
		if end > len(committedIDs) {
			end = len(committedIDs)
		}
		_, _ = col.DeleteBatch(committedIDs[start:end])
	}
}

// copyDataReader presents a contiguous io.Reader over a sequence of PG CopyData ('d')
// frames, terminating cleanly at CopyDone ('c') or failing on CopyFail ('f') or ctx cancellation.
type copyDataReader struct {
	ctx      context.Context
	wc       *wireConn
	nc       net.Conn
	cur      []byte
	done     bool
	failed   bool
	canceled bool
	failErr  error
}

func newCopyDataReader(ctx context.Context, wc *wireConn, nc net.Conn) (*copyDataReader, func()) {
	r := &copyDataReader{
		ctx: ctx,
		wc:  wc,
		nc:  nc,
	}
	if ctx == nil || nc == nil {
		return r, func() {}
	}
	stopCh := make(chan struct{})
	stoppedCh := make(chan struct{})
	go func() {
		defer close(stoppedCh)
		select {
		case <-ctx.Done():
			_ = nc.SetReadDeadline(time.Now())
		case <-stopCh:
		}
	}()
	stop := func() {
		close(stopCh)
		<-stoppedCh
		_ = nc.SetReadDeadline(time.Time{})
	}
	return r, stop
}

func (r *copyDataReader) checkCanceled() error {
	if r.ctx != nil {
		if err := r.ctx.Err(); err != nil {
			r.failed = true
			r.canceled = true
			r.failErr = MapError(err)
			return r.failErr
		}
	}
	return nil
}

func (r *copyDataReader) Read(p []byte) (int, error) {
	for len(r.cur) == 0 {
		if r.failed {
			return 0, r.failErr
		}
		if r.done {
			return 0, io.EOF
		}
		if err := r.nextFrame(); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.cur)
	r.cur = r.cur[n:]
	return n, nil
}

func (r *copyDataReader) nextFrame() error {
	for {
		if err := r.checkCanceled(); err != nil {
			return err
		}
		msgType, payload, err := r.wc.readMessage()
		if err != nil {
			if r.ctx != nil && r.ctx.Err() != nil {
				if r.nc != nil {
					_ = r.nc.SetReadDeadline(time.Time{})
				}
				return r.checkCanceled()
			}
			r.failed = true
			r.failErr = err
			return err
		}
		switch msgType {
		case msgCopyData:
			if len(payload) == 0 {
				continue
			}
			r.cur = payload
			return nil
		case msgCopyDone:
			if err := r.checkCanceled(); err != nil {
				return err
			}
			r.done = true
			return io.EOF
		case msgCopyFail:
			msg := "COPY failed by client"
			if len(payload) > 0 {
				if idx := indexByte(payload, 0); idx >= 0 {
					msg = string(payload[:idx])
				} else {
					msg = string(payload)
				}
			}
			r.done = true
			r.failed = true
			r.failErr = &PGError{Code: SQLStateQueryCanceled, Message: msg}
			return r.failErr
		case msgFlush, msgSync:
			// Per PostgreSQL COPY protocol, ignore Flush and Sync during COPY IN.
			continue
		default:
			r.failed = true
			r.failErr = &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("unexpected message %q during COPY IN", msgType)}
			return r.failErr
		}
	}
}

func (r *copyDataReader) waitDone() error {
	if r.failed {
		return r.failErr
	}
	if err := r.checkCanceled(); err != nil {
		return err
	}
	if r.done {
		return nil
	}
	for !r.done {
		err := r.nextFrame()
		if err == io.EOF {
			return r.checkCanceled()
		}
		if err != nil {
			return err
		}
		// Consume any trailing CopyData bytes (e.g. empty after trailer).
		r.cur = nil
	}
	return r.checkCanceled()
}

func (r *copyDataReader) drainToEnd() error {
	if r.done || r.canceled {
		return nil
	}
	r.cur = nil
	for !r.done {
		if err := r.checkCanceled(); err != nil {
			return err
		}
		msgType, _, err := r.wc.readMessage()
		if err != nil {
			if r.ctx != nil && r.ctx.Err() != nil {
				if r.nc != nil {
					_ = r.nc.SetReadDeadline(time.Time{})
				}
				return r.checkCanceled()
			}
			return err
		}
		switch msgType {
		case msgCopyData, msgFlush, msgSync:
			continue
		case msgCopyDone, msgCopyFail:
			r.done = true
			return nil
		default:
			return &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("unexpected message %q while draining COPY IN", msgType)}
		}
	}
	return nil
}

func readCopyBinaryRows(r io.Reader, m *rowCopyMapping, emit func(id []byte, vals []collections.RowValue) error) error {
	var hdr [19]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return wrapCopyReadErr(err, "incomplete PGCOPY binary header")
	}
	if !bytes.Equal(hdr[:11], pgCopyBinarySignature) {
		return &PGError{Code: SQLStateProtocolViolation, Message: "invalid PGCOPY binary signature"}
	}
	flags := binary.BigEndian.Uint32(hdr[11:15])
	if flags&0xffff0000 != 0 {
		return &PGError{Code: SQLStateFeatureNotSupported, Message: fmt.Sprintf("unsupported PGCOPY binary flags 0x%08x", flags)}
	}
	extLen := binary.BigEndian.Uint32(hdr[15:19])
	if extLen > 0 {
		if extLen > DefaultMaxFrameBytes {
			return ErrFrameTooLarge
		}
		if _, err := io.CopyN(io.Discard, r, int64(extLen)); err != nil {
			return wrapCopyReadErr(err, "incomplete PGCOPY header extension")
		}
	}

	numCopyCols := len(m.copyToSchemaIdx)
	numSchemaCols := len(m.schema.Columns)
	var fieldHdr [4]byte
	var countBuf [2]byte
	var cellScratch []byte

	for {
		if _, err := io.ReadFull(r, countBuf[:]); err != nil {
			if err == io.EOF {
				return nil
			}
			return wrapCopyReadErr(err, "unexpected EOF reading COPY tuple column count")
		}
		nFields := int(int16(binary.BigEndian.Uint16(countBuf[:])))
		if nFields == -1 {
			return nil // PGCOPY trailer
		}
		if nFields != numCopyCols {
			return &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("COPY binary tuple has %d fields, expected %d", nFields, numCopyCols)}
		}

		cells := make([]collections.RowValue, numSchemaCols)
		for si := range cells {
			cells[si] = collections.RowNull()
		}
		var explicitID []byte

		for ci := 0; ci < nFields; ci++ {
			if _, err := io.ReadFull(r, fieldHdr[:]); err != nil {
				return wrapCopyReadErr(err, "unexpected EOF reading COPY field length")
			}
			fLen := int(int32(binary.BigEndian.Uint32(fieldHdr[:])))
			si := m.copyToSchemaIdx[ci]
			if fLen == -1 {
				if si >= 0 && !m.schema.Columns[si].Nullable {
					return &PGError{Code: SQLStateNotNullViolation, Message: fmt.Sprintf("column %q cannot be NULL", m.schema.Columns[si].Name)}
				}
				if ci == m.copyIDIdx {
					return &PGError{Code: SQLStateNotNullViolation, Message: "_id cannot be NULL"}
				}
				continue
			}
			if fLen < 0 || fLen > DefaultMaxFrameBytes {
				return &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("invalid COPY field length %d", fLen)}
			}
			if cap(cellScratch) < fLen {
				cellScratch = make([]byte, fLen)
			}
			raw := cellScratch[:fLen]
			if fLen > 0 {
				if _, err := io.ReadFull(r, raw); err != nil {
					return wrapCopyReadErr(err, "unexpected EOF reading COPY field data")
				}
			}
			if ci == m.copyIDIdx {
				explicitID = append([]byte(nil), raw...)
				continue
			}
			sc := m.schema.Columns[si]
			rv, err := decodeCopyBinaryCell(raw, sc)
			if err != nil {
				return err
			}
			cells[si] = rv
		}

		id, err := resolveCopyRowID(m, cells, explicitID)
		if err != nil {
			return err
		}
		if err := emit(id, cells); err != nil {
			return err
		}
	}
}

func decodeCopyBinaryCell(raw []byte, sc collections.RowColumnDef) (collections.RowValue, error) {
	switch sc.Type {
	case collections.RowColInt64:
		switch len(raw) {
		case 8:
			return collections.RowInt64(int64(binary.BigEndian.Uint64(raw))), nil
		case 4:
			return collections.RowInt64(int64(int32(binary.BigEndian.Uint32(raw)))), nil
		case 2:
			return collections.RowInt64(int64(int16(binary.BigEndian.Uint16(raw)))), nil
		default:
			return collections.RowValue{}, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("column %q invalid binary int64 length %d", sc.Name, len(raw))}
		}
	case collections.RowColUint64:
		if len(raw) != 8 {
			return collections.RowValue{}, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("column %q invalid binary uint64 length %d", sc.Name, len(raw))}
		}
		return collections.RowUint64(binary.BigEndian.Uint64(raw)), nil
	case collections.RowColFloat64:
		switch len(raw) {
		case 8:
			return collections.RowFloat64(math.Float64frombits(binary.BigEndian.Uint64(raw))), nil
		case 4:
			return collections.RowFloat64(float64(math.Float32frombits(binary.BigEndian.Uint32(raw)))), nil
		default:
			return collections.RowValue{}, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("column %q invalid binary float64 length %d", sc.Name, len(raw))}
		}
	case collections.RowColBool:
		if len(raw) != 1 {
			return collections.RowValue{}, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("column %q invalid binary bool length %d", sc.Name, len(raw))}
		}
		return collections.RowBool(raw[0] != 0), nil
	case collections.RowColString:
		return collections.RowString(string(raw)), nil
	case collections.RowColBytes:
		cp := make([]byte, len(raw))
		copy(cp, raw)
		return collections.RowBytes(cp), nil
	case collections.RowColJSON:
		data := raw
		if len(data) > 0 && data[0] == 1 && !json.Valid(data) {
			data = data[1:]
		}
		if !json.Valid(data) {
			return collections.RowValue{}, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("column %q invalid JSON", sc.Name)}
		}
		cp := make([]byte, len(data))
		copy(cp, data)
		return collections.RowJSON(cp), nil
	default:
		return collections.RowValue{}, &PGError{Code: SQLStateFeatureNotSupported, Message: fmt.Sprintf("COPY BINARY unsupported column type %q", sc.Type)}
	}
}

type copyTextField struct {
	data   []byte
	isNull bool
}

func readCopyTextRows(r io.Reader, m *rowCopyMapping, emit func(id []byte, vals []collections.RowValue) error) error {
	numCopyCols := len(m.copyToSchemaIdx)
	numSchemaCols := len(m.schema.Columns)
	return readCopyTextLines(r, func(fields []copyTextField) error {
		if len(fields) != numCopyCols {
			return &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("COPY text row has %d fields, expected %d", len(fields), numCopyCols)}
		}
		cells := make([]collections.RowValue, numSchemaCols)
		for si := range cells {
			cells[si] = collections.RowNull()
		}
		var explicitID []byte
		for ci, f := range fields {
			si := m.copyToSchemaIdx[ci]
			if f.isNull {
				if si >= 0 && !m.schema.Columns[si].Nullable {
					return &PGError{Code: SQLStateNotNullViolation, Message: fmt.Sprintf("column %q cannot be NULL", m.schema.Columns[si].Name)}
				}
				if ci == m.copyIDIdx {
					return &PGError{Code: SQLStateNotNullViolation, Message: "_id cannot be NULL"}
				}
				continue
			}
			if ci == m.copyIDIdx {
				explicitID = append([]byte(nil), f.data...)
				continue
			}
			sc := m.schema.Columns[si]
			rv, err := decodeCopyTextCell(f.data, sc)
			if err != nil {
				return err
			}
			cells[si] = rv
		}
		id, err := resolveCopyRowID(m, cells, explicitID)
		if err != nil {
			return err
		}
		return emit(id, cells)
	})
}

func readCopyTextLines(r io.Reader, emit func(fields []copyTextField) error) error {
	var buf bytes.Buffer
	chunk := make([]byte, 16*1024)
	var fields []copyTextField

	processLine := func(line []byte) (stop bool, err error) {
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		if len(line) == 2 && line[0] == '\\' && line[1] == '.' {
			return true, nil
		}
		fields = splitCopyTextLine(fields[:0], line)
		return false, emit(fields)
	}

	for {
		n, err := r.Read(chunk)
		if n > 0 {
			buf.Write(chunk[:n])
			for {
				b := buf.Bytes()
				nl := bytes.IndexByte(b, '\n')
				if nl < 0 {
					break
				}
				line := b[:nl]
				stop, perr := processLine(line)
				buf.Next(nl + 1)
				if perr != nil {
					return perr
				}
				if stop {
					return nil
				}
			}
		}
		if err == io.EOF {
			if buf.Len() > 0 {
				if _, perr := processLine(buf.Bytes()); perr != nil {
					return perr
				}
			}
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func splitCopyTextLine(dst []copyTextField, line []byte) []copyTextField {
	start := 0
	for i := 0; i <= len(line); i++ {
		if i == len(line) || line[i] == '\t' {
			raw := line[start:i]
			if len(raw) == 2 && raw[0] == '\\' && raw[1] == 'N' {
				dst = append(dst, copyTextField{isNull: true})
			} else {
				dst = append(dst, copyTextField{data: unescapeCopyText(raw)})
			}
			start = i + 1
		}
	}
	return dst
}

func unescapeCopyText(raw []byte) []byte {
	if bytes.IndexByte(raw, '\\') < 0 {
		return raw
	}
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' || i+1 >= len(raw) {
			out = append(out, raw[i])
			continue
		}
		i++
		switch raw[i] {
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'v':
			out = append(out, '\v')
		case '\\':
			out = append(out, '\\')
		case '0', '1', '2', '3', '4', '5', '6', '7':
			val := int(raw[i] - '0')
			for digits := 1; digits < 3 && i+1 < len(raw); digits++ {
				next := raw[i+1]
				if next < '0' || next > '7' {
					break
				}
				i++
				val = (val << 3) | int(next-'0')
			}
			out = append(out, byte(val))
		case 'x':
			if i+1 < len(raw) {
				if hi, ok := hexDigitValue(raw[i+1]); ok {
					i++
					val := hi
					if i+1 < len(raw) {
						if lo, ok := hexDigitValue(raw[i+1]); ok {
							i++
							val = (val << 4) | lo
						}
					}
					out = append(out, val)
					continue
				}
			}
			out = append(out, 'x')
		default:
			out = append(out, raw[i])
		}
	}
	return out
}

func hexDigitValue(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

func decodeCopyTextCell(raw []byte, sc collections.RowColumnDef) (collections.RowValue, error) {
	switch sc.Type {
	case collections.RowColInt64:
		v, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil {
			return collections.RowValue{}, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("column %q invalid int64 %q", sc.Name, string(raw))}
		}
		return collections.RowInt64(v), nil
	case collections.RowColUint64:
		v, err := strconv.ParseUint(string(raw), 10, 64)
		if err != nil {
			return collections.RowValue{}, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("column %q invalid uint64 %q", sc.Name, string(raw))}
		}
		return collections.RowUint64(v), nil
	case collections.RowColFloat64:
		v, err := strconv.ParseFloat(string(raw), 64)
		if err != nil {
			return collections.RowValue{}, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("column %q invalid float64 %q", sc.Name, string(raw))}
		}
		return collections.RowFloat64(v), nil
	case collections.RowColBool:
		b, ok := parsePGBool(string(raw))
		if !ok {
			return collections.RowValue{}, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("column %q invalid bool %q", sc.Name, string(raw))}
		}
		return collections.RowBool(b), nil
	case collections.RowColString:
		return collections.RowString(string(raw)), nil
	case collections.RowColBytes:
		b, err := decodePGByteaText(raw)
		if err != nil {
			return collections.RowValue{}, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("column %q invalid bytea: %v", sc.Name, err)}
		}
		return collections.RowBytes(b), nil
	case collections.RowColJSON:
		if !json.Valid(raw) {
			return collections.RowValue{}, &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("column %q invalid JSON", sc.Name)}
		}
		cp := make([]byte, len(raw))
		copy(cp, raw)
		return collections.RowJSON(cp), nil
	default:
		return collections.RowValue{}, &PGError{Code: SQLStateFeatureNotSupported, Message: fmt.Sprintf("COPY TEXT unsupported column type %q", sc.Type)}
	}
}

func resolveCopyRowID(m *rowCopyMapping, cells []collections.RowValue, explicitID []byte) ([]byte, error) {
	if m.pkSchemaIdx >= 0 {
		pkID, err := copyRowValueToIDBytes(m.schema.Columns[m.pkSchemaIdx], cells[m.pkSchemaIdx])
		if err != nil {
			return nil, err
		}
		if len(explicitID) > 0 && !bytes.Equal(explicitID, pkID) {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("explicit _id %q conflicts with PRIMARY KEY %q", string(explicitID), string(pkID))}
		}
		return pkID, nil
	}
	if m.idSchemaIdx >= 0 {
		return copyRowValueToIDBytes(m.schema.Columns[m.idSchemaIdx], cells[m.idSchemaIdx])
	}
	if len(explicitID) > 0 {
		return explicitID, nil
	}
	return nil, &PGError{Code: SQLStateNotNullViolation, Message: "COPY into row_schema table requires _id or PRIMARY KEY column"}
}

func copyRowValueToIDBytes(col collections.RowColumnDef, v collections.RowValue) ([]byte, error) {
	if v.IsNull {
		return nil, &PGError{Code: SQLStateNotNullViolation, Message: fmt.Sprintf("PRIMARY KEY column %q cannot be NULL", col.Name)}
	}
	switch col.Type {
	case collections.RowColInt64:
		return strconv.AppendInt(nil, v.Int64, 10), nil
	case collections.RowColUint64:
		return strconv.AppendUint(nil, v.Uint64, 10), nil
	case collections.RowColString:
		if v.String == "" {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("PRIMARY KEY column %q cannot be empty", col.Name)}
		}
		return []byte(v.String), nil
	case collections.RowColBytes:
		if len(v.Bytes) == 0 {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("PRIMARY KEY column %q cannot be empty", col.Name)}
		}
		return append([]byte(nil), v.Bytes...), nil
	case collections.RowColFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("PRIMARY KEY column %q cannot be NaN or Inf", col.Name)}
		}
		f := v.Float64
		if f == 0 {
			f = 0
		}
		return strconv.AppendFloat(nil, f, 'g', -1, 64), nil
	case collections.RowColBool:
		if v.Bool {
			return []byte("true"), nil
		}
		return []byte("false"), nil
	default:
		return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: fmt.Sprintf("column %q of type %s cannot be row ID", col.Name, col.Type)}
	}
}

func wrapCopyReadErr(err error, msg string) error {
	if err == nil {
		return nil
	}
	if pgErr, ok := err.(*PGError); ok {
		return pgErr
	}
	return &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("%s: %v", msg, err)}
}
