package pgwire

import (
	"bytes"
	"context"
	"crypto/rand"
	stdsql "database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/buger/jsonparser"
	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	copyInitialCap           = 2000
	copyTxBatchRows          = 256
	copyTxBatchParams        = 8192
	copyJSONDefaultBatchSize = 256000
	copyJSONMaxBatchSize     = 1000000
	copyJSONMaxBatchBytes    = 64 << 20 // 64 MiB
	copyJSONMaxLineBytes     = 16 << 20 // 16 MiB
	copyJSONReadChunkBytes   = 64 << 10 // 64 KiB
)

var copyJSONIDNeedle = []byte(`"_id"`)

// copyMaxAtomicRows bounds the number of rows staged in memory for a single
// atomic COPY ... FROM STDIN import before publication. Rows are never
// published mid-stream; imports exceeding this limit fail closed before
// writing any rows.
var copyMaxAtomicRows = 100000

var pgCopyBinarySignature = []byte("PGCOPY\n\xff\r\n\x00")

type copyFormat uint8

const (
	copyFormatText copyFormat = iota
	copyFormatBinary
	copyFormatJSON
)

type copyOnError uint8

const (
	copyOnErrorStop copyOnError = iota
	copyOnErrorIgnore
)

type copySpec struct {
	table        string
	columns      []string
	binary       bool
	format       copyFormat
	onError      copyOnError
	hasOnError   bool
	batchSize    int
	hasBatchSize bool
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
//	COPY table FROM STDIN [WITH] (FORMAT json|ndjson [, ON_ERROR ignore|stop] [, BATCH_SIZE n])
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

	// Options: either parenthesized `(FORMAT binary|text|json|ndjson, ...)` or legacy `BINARY` / `CSV`
	if pos < len(toks) && toks[pos].Kind == tdbsql.TokLParen {
		pos++
		seenOpts := make(map[string]struct{}, 3)
		for pos < len(toks) && toks[pos].Kind != tdbsql.TokRParen {
			optName := strings.ToUpper(unquoteToken(toks[pos].Raw))
			if _, dup := seenOpts[optName]; dup {
				return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("COPY option %q specified more than once", optName)}
			}
			seenOpts[optName] = struct{}{}
			pos++
			switch optName {
			case "FORMAT":
				if pos >= len(toks) || toks[pos].Kind == tdbsql.TokComma || toks[pos].Kind == tdbsql.TokRParen {
					return nil, &PGError{Code: SQLStateSyntaxError, Message: "COPY FORMAT option missing value"}
				}
				fmtVal := strings.ToLower(unquoteToken(toks[pos].Raw))
				pos++
				switch fmtVal {
				case "binary":
					spec.binary = true
					spec.format = copyFormatBinary
				case "text":
					spec.binary = false
					spec.format = copyFormatText
				case "json", "ndjson", "jsonl":
					spec.binary = false
					spec.format = copyFormatJSON
				case "csv":
					return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY FORMAT csv is not supported"}
				default:
					return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("COPY format %q not recognized", fmtVal)}
				}
			case "ON_ERROR":
				if pos >= len(toks) || toks[pos].Kind == tdbsql.TokComma || toks[pos].Kind == tdbsql.TokRParen {
					return nil, &PGError{Code: SQLStateSyntaxError, Message: "COPY ON_ERROR option missing value"}
				}
				errVal := strings.ToLower(unquoteToken(toks[pos].Raw))
				pos++
				switch errVal {
				case "stop":
					spec.onError = copyOnErrorStop
					spec.hasOnError = true
				case "ignore":
					spec.onError = copyOnErrorIgnore
					spec.hasOnError = true
				default:
					return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("COPY ON_ERROR %q not recognized", errVal)}
				}
			case "BATCH_SIZE":
				if pos >= len(toks) || toks[pos].Kind == tdbsql.TokComma || toks[pos].Kind == tdbsql.TokRParen {
					return nil, &PGError{Code: SQLStateSyntaxError, Message: "COPY BATCH_SIZE option missing value"}
				}
				rawVal := unquoteToken(toks[pos].Raw)
				pos++
				if (rawVal == "-" || rawVal == "+") && pos < len(toks) && toks[pos].Kind != tdbsql.TokComma && toks[pos].Kind != tdbsql.TokRParen {
					rawVal += unquoteToken(toks[pos].Raw)
					pos++
				}
				n, err := strconv.Atoi(rawVal)
				if err != nil {
					return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("COPY BATCH_SIZE %q is not a valid integer", rawVal)}
				}
				if n <= 0 || n > copyJSONMaxBatchSize {
					return nil, &PGError{Code: SQLStateInvalidParameter, Message: fmt.Sprintf("COPY BATCH_SIZE must be between 1 and %d, got %d", copyJSONMaxBatchSize, n)}
				}
				spec.batchSize = n
				spec.hasBatchSize = true
			default:
				return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: fmt.Sprintf("COPY option %q is not supported", optName)}
			}
			if pos < len(toks) && toks[pos].Kind == tdbsql.TokComma {
				pos++
				if pos < len(toks) && toks[pos].Kind == tdbsql.TokRParen {
					return nil, &PGError{Code: SQLStateSyntaxError, Message: "COPY options trailing comma"}
				}
			} else if pos < len(toks) && toks[pos].Kind != tdbsql.TokRParen {
				return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("COPY options expected ',' or ')', got %q", toks[pos].Raw)}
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
				spec.format = copyFormatBinary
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
	if spec.format == copyFormatJSON {
		if len(spec.columns) > 0 {
			return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY FORMAT json does not support an explicit column list"}
		}
	} else {
		if spec.hasOnError {
			return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY ON_ERROR is only supported with FORMAT json"}
		}
		if spec.hasBatchSize {
			return nil, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY BATCH_SIZE is only supported with FORMAT json"}
		}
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

func (c *connHandler) handleCopy(ctx context.Context, sqlStr string, extended bool) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if c.txState == 'E' {
		return 0, ErrInFailedTxn
	}
	tx := c.activeTx()
	if tx == nil && c.txState == 'T' {
		return 0, fmt.Errorf("COPY inside a transaction: %w", tdbsql.ErrTransactionsUnsupported)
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

	var count int64
	if spec.format == copyFormatJSON {
		if c.tx != nil {
			return 0, &PGError{
				Code:    SQLStateFeatureNotSupported,
				Message: "COPY FORMAT json cannot run inside an explicit transaction block",
			}
		}
		if c.implicitTx != nil {
			return 0, &PGError{
				Code:    SQLStateFeatureNotSupported,
				Message: "COPY FORMAT json cannot run inside an implicit transaction from earlier extended-protocol DML; send Sync to finish the pipeline before retrying",
			}
		}
		if schema != nil {
			return 0, &PGError{
				Code:    SQLStateFeatureNotSupported,
				Message: "COPY FORMAT json requires a document collection",
			}
		}
		if col.StorageLayoutSummary().DocumentFormat == collections.DocumentFormatBSON {
			return 0, &PGError{
				Code:    SQLStateFeatureNotSupported,
				Message: "COPY FORMAT json is not supported for BSON collections",
			}
		}
		count, err = c.handleCopyJSON(ctx, col, spec)
	} else if schema != nil {
		count, err = c.handleCopyRowSchema(ctx, tx, col, schema, spec, extended)
	} else {
		count, err = c.handleCopyDocument(ctx, tx, col, spec, extended)
	}
	if err != nil || count == 0 {
		return count, err
	}
	if tx == nil {
		if err := c.srv.mgr.SealLegacyDurableWrite(); err != nil {
			return 0, MapError(&collections.CommitAmbiguousError{Operation: "COPY", Err: err})
		}
	}
	return count, nil
}

func quotePGIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

func preflightCopyTx(ctx context.Context, tx *stdsql.Tx, table, probeCol string) error {
	if tx == nil {
		return nil
	}
	probeSQL := fmt.Sprintf("INSERT INTO %s (%s) SELECT NULL WHERE FALSE", quotePGIdent(table), quotePGIdent(probeCol))
	if _, err := tx.ExecContext(ctx, probeSQL); err != nil {
		return MapError(err)
	}
	return nil
}

func copyRowValueToSQLArg(sc collections.RowColumnDef, v collections.RowValue) (any, error) {
	if v.IsNull {
		return nil, nil
	}
	switch sc.Type {
	case collections.RowColInt64:
		return v.Int64, nil
	case collections.RowColUint64:
		if v.Uint64 > math.MaxInt64 {
			return nil, &PGError{
				Code:    SQLStateInvalidParameter,
				Message: fmt.Sprintf("column %q uint64 value %d overflows int64 in transactional COPY", sc.Name, v.Uint64),
			}
		}
		return int64(v.Uint64), nil
	case collections.RowColFloat64:
		return v.Float64, nil
	case collections.RowColBool:
		return v.Bool, nil
	case collections.RowColString:
		return v.String, nil
	case collections.RowColBytes:
		return v.Bytes, nil
	case collections.RowColJSON:
		if sc.ArrayElementType != "" {
			return nil, &PGError{
				Code:    SQLStateFeatureNotSupported,
				Message: fmt.Sprintf("transactional COPY on array column %q is not supported", sc.Name),
			}
		}
		return string(v.Bytes), nil
	default:
		return nil, &PGError{
			Code:    SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("transactional COPY unsupported column type %q", sc.Type),
		}
	}
}

func execCopyInsertChunksInTx(
	ctx context.Context,
	tx *stdsql.Tx,
	table string,
	cols []string,
	totalRows int,
	fillRow func(rowIdx int, dst []any) error,
) error {
	numCols := len(cols)
	if totalRows == 0 || numCols == 0 {
		return nil
	}
	rowsPerChunk := copyTxBatchRows
	if rowsPerChunk*numCols > copyTxBatchParams {
		rowsPerChunk = copyTxBatchParams / numCols
		if rowsPerChunk < 1 {
			rowsPerChunk = 1
		}
	}

	var prefix strings.Builder
	prefix.WriteString("INSERT INTO ")
	prefix.WriteString(quotePGIdent(table))
	prefix.WriteString(" (")
	for i, col := range cols {
		if i > 0 {
			prefix.WriteString(", ")
		}
		prefix.WriteString(quotePGIdent(col))
	}
	prefix.WriteString(") VALUES ")
	prefixStr := prefix.String()

	buildInsertSQL := func(chunkRows int) string {
		var sb strings.Builder
		sb.Grow(len(prefixStr) + chunkRows*(numCols*5+4))
		sb.WriteString(prefixStr)
		paramIdx := 1
		for r := 0; r < chunkRows; r++ {
			if r > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte('(')
			for ci := 0; ci < numCols; ci++ {
				if ci > 0 {
					sb.WriteString(", ")
				}
				sb.WriteByte('$')
				sb.WriteString(strconv.Itoa(paramIdx))
				paramIdx++
			}
			sb.WriteByte(')')
		}
		return sb.String()
	}

	var fullChunkSQL string
	if totalRows >= rowsPerChunk {
		fullChunkSQL = buildInsertSQL(rowsPerChunk)
	}
	args := make([]any, rowsPerChunk*numCols)

	for start := 0; start < totalRows; start += rowsPerChunk {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := start + rowsPerChunk
		if end > totalRows {
			end = totalRows
		}
		chunkRows := end - start
		chunkArgs := args[:chunkRows*numCols]
		for r := 0; r < chunkRows; r++ {
			rowSlice := chunkArgs[r*numCols : (r+1)*numCols]
			if err := fillRow(start+r, rowSlice); err != nil {
				return err
			}
		}
		var stmtSQL string
		if chunkRows == rowsPerChunk && fullChunkSQL != "" {
			stmtSQL = fullChunkSQL
		} else {
			stmtSQL = buildInsertSQL(chunkRows)
		}
		if _, err := tx.ExecContext(ctx, stmtSQL, chunkArgs...); err != nil {
			return MapError(err)
		}
	}
	return nil
}

func execCopyRowBatchInTx(
	ctx context.Context,
	tx *stdsql.Tx,
	table string,
	schema *collections.RowSchema,
	mapping *rowCopyMapping,
	explicitCols []string,
	ids [][]byte,
	rows [][]collections.RowValue,
) error {
	cols := explicitCols
	if len(cols) == 0 {
		cols = make([]string, len(schema.Columns))
		for i, sc := range schema.Columns {
			cols[i] = sc.Name
		}
	}
	return execCopyInsertChunksInTx(ctx, tx, table, cols, len(rows), func(rowIdx int, dst []any) error {
		row := rows[rowIdx]
		for ci := range cols {
			if ci == mapping.copyIDIdx {
				dst[ci] = string(ids[rowIdx])
				continue
			}
			si := mapping.copyToSchemaIdx[ci]
			arg, err := copyRowValueToSQLArg(schema.Columns[si], row[si])
			if err != nil {
				return err
			}
			dst[ci] = arg
		}
		return nil
	})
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

func (c *connHandler) handleCopyRowSchema(ctx context.Context, tx *stdsql.Tx, col *collections.Collection, schema *collections.RowSchema, spec *copySpec, extended bool) (int64, error) {
	mapping, err := buildRowCopyMapping(spec.table, schema, spec.columns)
	if err != nil {
		return 0, err
	}
	if tx != nil {
		probeCol := "_id"
		if len(spec.columns) > 0 {
			probeCol = spec.columns[0]
		} else if len(schema.Columns) > 0 {
			probeCol = schema.Columns[0].Name
		}
		if err := preflightCopyTx(ctx, tx, spec.table, probeCol); err != nil {
			return 0, err
		}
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
	ids := make([][]byte, 0, copyInitialCap)
	rows := make([][]collections.RowValue, 0, copyInitialCap)
	maxRows := copyMaxAtomicRows

	stageRow := func(id []byte, vals []collections.RowValue) error {
		if len(rows) >= maxRows {
			return &PGError{
				Code:    SQLStateProgramLimitExceeded,
				Message: fmt.Sprintf("COPY exceeds maximum atomic import limit (%d rows)", maxRows),
			}
		}
		ids = append(ids, id)
		rows = append(rows, vals)
		return nil
	}

	var parseErr error
	if spec.binary {
		parseErr = readCopyBinaryRows(stream, mapping, stageRow)
	} else {
		parseErr = readCopyTextRows(stream, c.srv.cfg.MaxFrameBytes, mapping, stageRow)
	}

	if parseErr != nil {
		// Return immediately so the caller sends and flushes ErrorResponse before
		// waiting on any further producer messages. Mark any already-pipelined
		// trailing COPY frames for discard in runLoop.
		if !stream.done {
			c.discardTrailingCopy = true
		}
		return 0, parseErr
	}
	// Ensure we consumed CopyDone cleanly (transport EOF without CopyDone aborts).
	if err := stream.waitDone(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(rows) > 0 {
		if tx != nil {
			if err := execCopyRowBatchInTx(ctx, tx, spec.table, schema, mapping, spec.columns, ids, rows); err != nil {
				return 0, MapError(err)
			}
		} else {
			if _, err := col.InsertRowBatch(ids, rows); err != nil {
				return 0, MapError(err)
			}
		}
	}
	return int64(len(rows)), nil
}

func (c *connHandler) handleCopyDocument(ctx context.Context, tx *stdsql.Tx, col *collections.Collection, spec *copySpec, extended bool) (int64, error) {
	if len(spec.columns) == 0 {
		return 0, &PGError{Code: SQLStateSyntaxError, Message: "COPY into document table requires an explicit column list"}
	}
	if spec.binary {
		return 0, &PGError{Code: SQLStateFeatureNotSupported, Message: "COPY BINARY requires a typed row-schema table"}
	}
	if tx != nil {
		if err := preflightCopyTx(ctx, tx, spec.table, spec.columns[0]); err != nil {
			return 0, err
		}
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
	var ids [][]byte
	var docs [][]byte
	var txRows [][]any
	if tx != nil {
		txRows = make([][]any, 0, copyInitialCap)
	} else {
		ids = make([][]byte, 0, copyInitialCap)
		docs = make([][]byte, 0, copyInitialCap)
	}
	maxRows := copyMaxAtomicRows

	parseErr := readCopyTextLines(stream, c.srv.cfg.MaxFrameBytes, func(fields []copyTextField) error {
		if len(fields) != numCols {
			return &PGError{Code: SQLStateInvalidTextRepr, Message: fmt.Sprintf("COPY expected %d columns, got %d", numCols, len(fields))}
		}
		if tx != nil {
			if len(txRows) >= maxRows {
				return &PGError{
					Code:    SQLStateProgramLimitExceeded,
					Message: fmt.Sprintf("COPY exceeds maximum atomic import limit (%d rows)", maxRows),
				}
			}
			rowVals := make([]any, numCols)
			for i, f := range fields {
				if i == idColIdx && f.isNull {
					return &PGError{Code: SQLStateNotNullViolation, Message: "_id cannot be NULL"}
				}
				if f.isNull {
					rowVals[i] = nil
				} else {
					rowVals[i] = string(f.data)
				}
			}
			txRows = append(txRows, rowVals)
			return nil
		}
		if len(docs) >= maxRows {
			return &PGError{
				Code:    SQLStateProgramLimitExceeded,
				Message: fmt.Sprintf("COPY exceeds maximum atomic import limit (%d rows)", maxRows),
			}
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
		return nil
	})

	if parseErr != nil {
		if !stream.done {
			c.discardTrailingCopy = true
		}
		return 0, parseErr
	}
	if err := stream.waitDone(); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if tx != nil {
		if len(txRows) > 0 {
			err := execCopyInsertChunksInTx(ctx, tx, spec.table, spec.columns, len(txRows), func(rowIdx int, dst []any) error {
				copy(dst, txRows[rowIdx])
				return nil
			})
			if err != nil {
				return 0, err
			}
		}
		return int64(len(txRows)), nil
	}
	if len(docs) > 0 {
		var err error
		if format == collections.DocumentFormatTemplateV1 {
			var enc collections.TemplateV1Encoder
			encoded := make([][]byte, len(docs))
			for i, rawJSON := range docs {
				b, encErr := enc.EncodeDocumentJSON(rawJSON)
				if encErr != nil {
					return 0, MapError(encErr)
				}
				encoded[i] = b
			}
			_, err = col.InsertBatchWithTemplateV1Encoder(ids, encoded, &enc)
		} else {
			_, err = col.InsertBatch(ids, docs)
		}
		if err != nil {
			return 0, MapError(err)
		}
	}
	return int64(len(docs)), nil
}

func trimCopyJSONLine(line []byte) []byte {
	start := 0
	for start < len(line) && (line[start] == ' ' || line[start] == '\t' || line[start] == '\r') {
		start++
	}
	end := len(line)
	for end > start && (line[end-1] == ' ' || line[end-1] == '\t' || line[end-1] == '\r') {
		end--
	}
	return line[start:end]
}

// handleCopyJSON streams newline-delimited JSON objects from COPY ... FROM STDIN
// (FORMAT json|ndjson) directly into col.InsertBatchContext in bounded chunks
// without per-row map[string]any unmarshal/remarshal.
func (c *connHandler) handleCopyJSON(ctx context.Context, col *collections.Collection, spec *copySpec) (int64, error) {
	if err := c.wc.writeCopyInResponse(0, []int16{FormatText}); err != nil {
		return 0, err
	}
	if err := c.wc.flush(); err != nil {
		return 0, err
	}

	batchSize := spec.batchSize
	if batchSize <= 0 {
		batchSize = copyJSONDefaultBatchSize
	}
	maxLineBytes := copyJSONMaxLineBytes
	if c.srv.cfg.MaxFrameBytes > 0 && c.srv.cfg.MaxFrameBytes < maxLineBytes {
		maxLineBytes = c.srv.cfg.MaxFrameBytes
	}
	initCap := batchSize
	if initCap > copyInitialCap {
		initCap = copyInitialCap
	}

	var prefixBytes [8]byte
	if _, err := rand.Read(prefixBytes[:]); err != nil {
		return 0, MapError(err)
	}
	var idPrefix [16]byte
	hex.Encode(idPrefix[:], prefixBytes[:])

	stream, stopCancel := newCopyDataReader(ctx, c.wc, c.nc)
	defer stopCancel()

	docFormat := col.StorageLayoutSummary().DocumentFormat
	ids := make([][]byte, 0, initCap)
	docs := make([][]byte, 0, initCap)
	lineNums := make([]int64, 0, initCap)
	var encodedDocs [][]byte
	var idArena []byte
	var docArena []byte
	var batchBytes int
	var totalInserted int64
	var seq uint64
	var lineNum int64

	annotateCommittedPrefix := func(err error) error {
		if err == nil || totalInserted == 0 {
			return err
		}
		var pgErr *PGError
		if errors.As(err, &pgErr) && pgErr != nil {
			return &PGError{
				Code:    pgErr.Code,
				Message: fmt.Sprintf("%s (committed %d rows in earlier batches)", pgErr.Message, totalInserted),
			}
		}
		return fmt.Errorf("%w (committed %d rows in earlier batches)", err, totalInserted)
	}

	appendGeneratedID := func() []byte {
		seq++
		var seqBytes [8]byte
		binary.BigEndian.PutUint64(seqBytes[:], seq)
		var seqHex [16]byte
		hex.Encode(seqHex[:], seqBytes[:])
		start := len(idArena)
		idArena = append(idArena, idPrefix[:]...)
		idArena = append(idArena, seqHex[:]...)
		return idArena[start:len(idArena):len(idArena)]
	}

	resetBatch := func() {
		ids = ids[:0]
		docs = docs[:0]
		lineNums = lineNums[:0]
		if cap(docArena) > copyJSONMaxBatchBytes*2 {
			docArena = nil
		} else {
			docArena = docArena[:0]
		}
		if cap(idArena) > copyJSONMaxBatchBytes {
			idArena = nil
		} else {
			idArena = idArena[:0]
		}
		batchBytes = 0
	}

	flushBatch := func() error {
		if len(docs) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return MapError(err)
		}
		if err := c.srv.mgr.ValidateCollectionIncarnation(col); err != nil {
			return MapError(err)
		}
		insertedInBatch := 0
		if docFormat == collections.DocumentFormatTemplateV1 {
			var enc collections.TemplateV1Encoder
			if cap(encodedDocs) < len(docs) {
				encodedDocs = make([][]byte, 0, len(docs))
			} else {
				encodedDocs = encodedDocs[:0]
			}
			validIDs := ids[:0]
			for i, rawJSON := range docs {
				b, encErr := enc.EncodeDocumentJSON(rawJSON)
				if encErr != nil {
					if spec.onError == copyOnErrorIgnore {
						continue
					}
					return &PGError{
						Code:    SQLStateInvalidTextRepr,
						Message: fmt.Sprintf("COPY FORMAT json invalid template-v1 document on line %d: %v", lineNums[i], encErr),
					}
				}
				encodedDocs = append(encodedDocs, b)
				validIDs = append(validIDs, ids[i])
			}
			if len(encodedDocs) == 0 {
				clear(encodedDocs)
				encodedDocs = encodedDocs[:0]
				resetBatch()
				return nil
			}
			if err := ctx.Err(); err != nil {
				clear(encodedDocs)
				encodedDocs = encodedDocs[:0]
				return MapError(err)
			}
			if err := c.srv.mgr.ValidateCollectionIncarnation(col); err != nil {
				clear(encodedDocs)
				encodedDocs = encodedDocs[:0]
				return MapError(err)
			}
			if col.RLSEnabled() {
				if _, err := col.InsertBatchContext(ctx, validIDs, encodedDocs); err != nil {
					clear(encodedDocs)
					encodedDocs = encodedDocs[:0]
					return MapError(err)
				}
			} else {
				if _, err := col.InsertBatchWithTemplateV1Encoder(validIDs, encodedDocs, &enc); err != nil {
					clear(encodedDocs)
					encodedDocs = encodedDocs[:0]
					return MapError(err)
				}
			}
			insertedInBatch = len(encodedDocs)
			clear(encodedDocs)
			encodedDocs = encodedDocs[:0]
		} else {
			if _, err := col.InsertBatchContext(ctx, ids, docs); err != nil {
				return MapError(err)
			}
			insertedInBatch = len(docs)
		}
		totalInserted += int64(insertedInBatch)
		resetBatch()
		return nil
	}

	processLine := func(rawLine []byte) error {
		lineNum++
		line := trimCopyJSONLine(rawLine)
		if len(line) == 0 {
			return nil
		}
		if line[0] != '{' || !json.Valid(line) {
			if spec.onError == copyOnErrorIgnore {
				return nil
			}
			return &PGError{
				Code:    SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("COPY FORMAT json invalid JSON object on line %d", lineNum),
			}
		}
		var id []byte
		if bytes.Contains(line, copyJSONIDNeedle) || bytes.IndexByte(line, '\\') >= 0 {
			explicitID, dupID := extractCopyJSONExplicitID(line)
			if dupID {
				if spec.onError == copyOnErrorIgnore {
					return nil
				}
				return &PGError{
					Code:    SQLStateInvalidTextRepr,
					Message: fmt.Sprintf("COPY FORMAT json duplicate top-level _id on line %d", lineNum),
				}
			}
			if len(explicitID) > 0 {
				start := len(idArena)
				idArena = append(idArena, explicitID...)
				id = idArena[start:len(idArena):len(idArena)]
			}
		}
		if len(id) == 0 {
			id = appendGeneratedID()
		}
		start := len(docArena)
		docArena = append(docArena, line...)
		docs = append(docs, docArena[start:len(docArena):len(docArena)])
		ids = append(ids, id)
		lineNums = append(lineNums, lineNum)
		batchBytes += len(line)
		if len(docs) >= batchSize || batchBytes >= copyJSONMaxBatchBytes {
			return flushBatch()
		}
		return nil
	}

	chunk := make([]byte, copyJSONReadChunkBytes)
	var carry []byte
	var streamErr error

	for {
		n, readErr := stream.Read(chunk)
		if n > 0 {
			data := chunk[:n]
			for len(data) > 0 {
				nl := bytes.IndexByte(data, '\n')
				if nl < 0 {
					if len(carry)+len(data) > maxLineBytes {
						streamErr = &PGError{
							Code:    SQLStateProgramLimitExceeded,
							Message: fmt.Sprintf("COPY FORMAT json line exceeds maximum size (%d bytes)", maxLineBytes),
						}
						break
					}
					carry = append(carry, data...)
					break
				}
				seg := data[:nl]
				data = data[nl+1:]
				if len(carry) > 0 {
					if len(carry)+len(seg) > maxLineBytes {
						streamErr = &PGError{
							Code:    SQLStateProgramLimitExceeded,
							Message: fmt.Sprintf("COPY FORMAT json line exceeds maximum size (%d bytes)", maxLineBytes),
						}
						break
					}
					carry = append(carry, seg...)
					if err := processLine(carry); err != nil {
						streamErr = err
						break
					}
					carry = carry[:0]
				} else {
					if len(seg) > maxLineBytes {
						streamErr = &PGError{
							Code:    SQLStateProgramLimitExceeded,
							Message: fmt.Sprintf("COPY FORMAT json line exceeds maximum size (%d bytes)", maxLineBytes),
						}
						break
					}
					if err := processLine(seg); err != nil {
						streamErr = err
						break
					}
				}
			}
			if streamErr != nil {
				break
			}
		}
		if readErr == io.EOF {
			if stream.done && len(carry) > 0 {
				if err := processLine(carry); err != nil {
					streamErr = err
				}
				carry = carry[:0]
			}
			break
		}
		if readErr != nil {
			streamErr = wrapCopyReadErr(readErr, "COPY FORMAT json read failed")
			break
		}
	}

	if streamErr != nil {
		if !stream.done {
			c.discardTrailingCopy = true
		}
		return 0, annotateCommittedPrefix(streamErr)
	}
	if err := stream.waitDone(); err != nil {
		return 0, annotateCommittedPrefix(err)
	}
	if err := ctx.Err(); err != nil {
		return 0, annotateCommittedPrefix(MapError(err))
	}
	if err := flushBatch(); err != nil {
		return 0, annotateCommittedPrefix(err)
	}
	return totalInserted, nil
}

// extractCopyJSONExplicitID inspects top-level object keys to extract a single
// string "_id" field (including escaped key forms like "\u005fid") and rejects
// duplicate top-level "_id" fields so storage key and document payload never diverge.
func extractCopyJSONExplicitID(line []byte) (id string, duplicate bool) {
	seen := 0
	var foundID string
	_ = jsonparser.ObjectEach(line, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
		// jsonparser.ObjectEach already unescapes property names before invoking the callback.
		if string(key) != "_id" {
			return nil
		}
		seen++
		if seen > 1 {
			return errors.New("duplicate _id")
		}
		if dataType == jsonparser.String && len(value) > 0 {
			if bytes.IndexByte(value, '\\') >= 0 {
				if unescaped, err := jsonparser.Unescape(value, nil); err == nil {
					foundID = string(unescaped)
				}
			} else {
				foundID = string(value)
			}
		}
		return nil
	})
	if seen > 1 {
		return "", true
	}
	return foundID, false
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
			if !r.done {
				r.failed = true
				r.failErr = &PGError{Code: SQLStateProtocolViolation, Message: "unexpected EOF during COPY before CopyDone"}
				return r.failErr
			}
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
			return wrapCopyReadErr(err, "unexpected EOF reading COPY binary trailer")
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
		if sc.ArrayElementType != "" {
			return collections.RowValue{}, &PGError{Code: SQLStateFeatureNotSupported, Message: fmt.Sprintf("COPY BINARY on array column %q is not supported", sc.Name)}
		}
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

func readCopyTextRows(r io.Reader, maxRecordBytes int, m *rowCopyMapping, emit func(id []byte, vals []collections.RowValue) error) error {
	numCopyCols := len(m.copyToSchemaIdx)
	numSchemaCols := len(m.schema.Columns)
	return readCopyTextLines(r, maxRecordBytes, func(fields []copyTextField) error {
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

func readCopyTextLines(r io.Reader, maxRecordBytes int, emit func(fields []copyTextField) error) error {
	if maxRecordBytes <= 0 {
		maxRecordBytes = DefaultMaxFrameBytes
	}
	var buf bytes.Buffer
	chunk := make([]byte, 16*1024)
	var fields []copyTextField
	scanPos := 0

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
				rel := bytes.IndexByte(b[scanPos:], '\n')
				if rel < 0 {
					scanPos = len(b)
					if len(b) > maxRecordBytes {
						return &PGError{
							Code:    SQLStateProgramLimitExceeded,
							Message: fmt.Sprintf("COPY text record exceeds maximum size (%d bytes)", maxRecordBytes),
						}
					}
					break
				}
				nl := scanPos + rel
				if nl > maxRecordBytes {
					return &PGError{
						Code:    SQLStateProgramLimitExceeded,
						Message: fmt.Sprintf("COPY text record exceeds maximum size (%d bytes)", maxRecordBytes),
					}
				}
				line := b[:nl]
				stop, perr := processLine(line)
				buf.Next(nl + 1)
				scanPos = 0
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
				if buf.Len() > maxRecordBytes {
					return &PGError{
						Code:    SQLStateProgramLimitExceeded,
						Message: fmt.Sprintf("COPY text record exceeds maximum size (%d bytes)", maxRecordBytes),
					}
				}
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
		if sc.ArrayElementType != "" {
			return collections.RowValue{}, &PGError{Code: SQLStateFeatureNotSupported, Message: fmt.Sprintf("COPY TEXT on array column %q is not supported", sc.Name)}
		}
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
	idBytes, err := tdbsql.EncodeRowPrimaryKeyID(col, v)
	if err != nil {
		code := SQLStateInvalidParameter
		switch col.Type {
		case collections.RowColInt64, collections.RowColUint64, collections.RowColString, collections.RowColBytes, collections.RowColFloat64, collections.RowColBool:
		default:
			code = SQLStateFeatureNotSupported
		}
		return nil, &PGError{Code: code, Message: err.Error()}
	}
	return idBytes, nil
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
