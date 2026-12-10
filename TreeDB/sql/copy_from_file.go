package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

const (
	copyFromFileMaxWorkers   = 1024
	copyFromFileMaxBatchSize = 1_000_000
)

// ErrCopyFromFileDisabled is returned when COPY <table> FROM '<path_or_glob>'
// is executed on a Connector or Server that has not opted in via
// WithAllowCopyFromFile(true) / Config.AllowCopyFromFile.
var ErrCopyFromFileDisabled = &SQLStateError{
	Code:    "42501",
	Message: "treedb/sql: COPY FROM file is disabled (enable WithAllowCopyFromFile(true) to allow local file ingest)",
}

// ErrCopyFromPathDenied is returned when a COPY <table> FROM '<path_or_glob>'
// path resolves outside all configured CopyFromRoots directories.
var ErrCopyFromPathDenied = &SQLStateError{
	Code:    "42501",
	Message: "treedb/sql: COPY FROM path is outside allowed roots",
}

// WithAllowCopyFromFile enables or disables SQL `COPY <table> FROM '<path_or_glob>'`.
// Disabled (fail-closed) by default so untrusted remote connections cannot read
// arbitrary server-side files.
func WithAllowCopyFromFile(allow bool) Option {
	return func(c *connectorConfig) {
		c.allowCopyFromFile = allow
	}
}

// WithCopyFromRoots restricts `COPY <table> FROM '<path_or_glob>'` to files
// whose symlink-resolved canonical paths reside within one of the configured
// root directories. When empty and WithAllowCopyFromFile(true) is set, any
// readable file path is permitted.
func WithCopyFromRoots(roots []string) Option {
	cloned := make([]string, len(roots))
	copy(cloned, roots)
	return func(c *connectorConfig) {
		c.copyFromRoots = cloned
	}
}

// CopyFromFileSpec holds the parsed specification of a
// `COPY <table> [(cols)] FROM '<path_or_glob>' (...)` statement.
type CopyFromFileSpec struct {
	Table          string
	ExplicitSchema bool
	Columns        []string
	Pattern        string
	Format         collections.IngestFilesFormat
	OnError        collections.IngestFilesOnError
	Workers        int
	BatchSize      int
	HasHeader      bool
}

// IsCopyFromFileStatement reports whether sqlStr is a `COPY ... FROM '<path>'`
// statement (as opposed to `COPY ... FROM STDIN` or other SQL statements).
func IsCopyFromFileStatement(sqlStr string) bool {
	lex := NewLexer(sqlStr)
	first := lex.Next()
	if first.Kind != TokIdent || !strings.EqualFold(first.Raw, "COPY") {
		return false
	}
	// Advance past table name and optional column list to find FROM.
	tok := lex.Next()
	if tok.Kind == TokEOF || tok.Kind == TokError {
		return false
	}
	// Optional schema.table qualification.
	next := lex.Next()
	if next.Kind == TokDot {
		_ = lex.Next()
		next = lex.Next()
	}
	// Optional column list (...)
	if next.Kind == TokLParen {
		depth := 1
		for depth > 0 {
			t := lex.Next()
			if t.Kind == TokEOF || t.Kind == TokError {
				return false
			}
			if t.Kind == TokLParen {
				depth++
			} else if t.Kind == TokRParen {
				depth--
			}
		}
		next = lex.Next()
	}
	if !strings.EqualFold(next.Raw, "FROM") {
		return false
	}
	src := lex.Next()
	return src.Kind == TokString
}

// ParseCopyFromFileStatement parses:
//
//	COPY <table> [(col1, col2, ...)] FROM '<path_or_glob>' [WITH]
//	  [(FORMAT json|ndjson|jsonl|tsv|parquet, ON_ERROR stop|ignore, WORKERS N, BATCH_SIZE M, HEADER [true|false])]
func ParseCopyFromFileStatement(sqlStr string) (*CopyFromFileSpec, error) {
	lex := NewLexer(sqlStr)
	var toks []Token
	for {
		tok := lex.Next()
		if tok.Kind == TokError {
			return nil, fmt.Errorf("%w: COPY syntax error near %q", ErrSyntax, tok.Raw)
		}
		if tok.Kind == TokEOF {
			break
		}
		if tok.Kind == TokSemicolon {
			// Reject trailing tokens after semicolon.
			for {
				after := lex.Next()
				if after.Kind == TokEOF {
					break
				}
				if after.Kind == TokSemicolon {
					continue
				}
				return nil, fmt.Errorf("%w: unexpected token %q after COPY statement", ErrSyntax, after.Raw)
			}
			break
		}
		toks = append(toks, tok)
	}
	pos := 0
	if pos >= len(toks) || !strings.EqualFold(toks[pos].Raw, "COPY") {
		return nil, fmt.Errorf("%w: expected COPY", ErrSyntax)
	}
	pos++
	if pos >= len(toks) {
		return nil, fmt.Errorf("%w: COPY missing table name", ErrSyntax)
	}
	tableName, ok := copyTokenIdent(toks[pos])
	if !ok {
		return nil, fmt.Errorf("%w: COPY invalid table name %q", ErrSyntax, toks[pos].Raw)
	}
	pos++
	// Allow schema.table (strip public. prefix or keep qualified name).
	explicitSchema := false
	if pos+1 < len(toks) && toks[pos].Kind == TokDot {
		explicitSchema = true
		pos++
		subTable, subOK := copyTokenIdent(toks[pos])
		if !subOK {
			return nil, fmt.Errorf("%w: COPY invalid table name %q", ErrSyntax, toks[pos].Raw)
		}
		if strings.EqualFold(tableName, "public") {
			tableName = subTable
		} else {
			tableName = tableName + "." + subTable
		}
		pos++
	}

	spec := &CopyFromFileSpec{
		Table:          tableName,
		ExplicitSchema: explicitSchema,
		OnError:        collections.IngestFilesOnErrorStop,
	}

	// Optional column list: (c1, c2, ...)
	if pos < len(toks) && toks[pos].Kind == TokLParen {
		pos++
		for pos < len(toks) {
			col, ok := copyTokenIdent(toks[pos])
			if !ok {
				return nil, fmt.Errorf("%w: COPY invalid column name %q", ErrSyntax, toks[pos].Raw)
			}
			spec.Columns = append(spec.Columns, col)
			pos++
			if pos < len(toks) && toks[pos].Kind == TokComma {
				pos++
				continue
			}
			break
		}
		if pos >= len(toks) || toks[pos].Kind != TokRParen {
			return nil, fmt.Errorf("%w: COPY column list missing closing ')'", ErrSyntax)
		}
		pos++
	}

	if pos >= len(toks) || !strings.EqualFold(toks[pos].Raw, "FROM") {
		return nil, fmt.Errorf("%w: COPY expected FROM", ErrSyntax)
	}
	pos++
	if pos >= len(toks) || toks[pos].Kind != TokString {
		return nil, fmt.Errorf("%w: COPY FROM requires a single-quoted file path or glob pattern", ErrSyntax)
	}
	decodedPattern, err := decodeSQLStringToken(toks[pos])
	if err != nil {
		return nil, fmt.Errorf("%w: invalid COPY FROM path string: %v", ErrSyntax, err)
	}
	spec.Pattern = decodedPattern
	if strings.TrimSpace(spec.Pattern) == "" {
		return nil, &SQLStateError{Code: "22023", Message: "treedb/sql: COPY FROM path cannot be empty"}
	}
	pos++

	// Optional WITH
	if pos < len(toks) && strings.EqualFold(toks[pos].Raw, "WITH") {
		pos++
	}

	// Optional parenthesized option list: (FORMAT ..., ON_ERROR ..., WORKERS ..., BATCH_SIZE ..., HEADER ...)
	if pos < len(toks) && toks[pos].Kind == TokLParen {
		pos++
		seen := make(map[string]struct{}, 5)
		for pos < len(toks) && toks[pos].Kind != TokRParen {
			optName := strings.ToUpper(unquoteCopyToken(toks[pos]))
			if _, dup := seen[optName]; dup {
				return nil, fmt.Errorf("%w: COPY option %q specified more than once", ErrSyntax, optName)
			}
			seen[optName] = struct{}{}
			pos++
			switch optName {
			case "FORMAT":
				if pos >= len(toks) || toks[pos].Kind == TokComma || toks[pos].Kind == TokRParen {
					return nil, fmt.Errorf("%w: COPY FORMAT option missing value", ErrSyntax)
				}
				val := strings.ToLower(unquoteCopyToken(toks[pos]))
				pos++
				switch val {
				case "json":
					spec.Format = collections.IngestFilesFormatJSON
				case "ndjson":
					spec.Format = collections.IngestFilesFormatNDJSON
				case "jsonl":
					spec.Format = collections.IngestFilesFormatJSONL
				case "tsv":
					spec.Format = collections.IngestFilesFormatTSV
				case "parquet":
					spec.Format = collections.IngestFilesFormatParquet
				default:
					return nil, &SQLStateError{Code: "22023", Message: fmt.Sprintf("treedb/sql: COPY FORMAT %q not supported (expected json, ndjson, jsonl, tsv, or parquet)", val)}
				}

			case "ON_ERROR":
				if pos >= len(toks) || toks[pos].Kind == TokComma || toks[pos].Kind == TokRParen {
					return nil, fmt.Errorf("%w: COPY ON_ERROR option missing value", ErrSyntax)
				}
				val := strings.ToLower(unquoteCopyToken(toks[pos]))
				pos++
				switch val {
				case "stop":
					spec.OnError = collections.IngestFilesOnErrorStop
				case "ignore":
					spec.OnError = collections.IngestFilesOnErrorIgnore
				default:
					return nil, &SQLStateError{Code: "22023", Message: fmt.Sprintf("treedb/sql: COPY ON_ERROR %q not recognized (expected stop or ignore)", val)}
				}

			case "WORKERS":
				n, nextPos, err := parseCopyPositiveInt(toks, pos, "WORKERS", copyFromFileMaxWorkers)
				if err != nil {
					return nil, err
				}
				spec.Workers = n
				pos = nextPos

			case "BATCH_SIZE":
				n, nextPos, err := parseCopyPositiveInt(toks, pos, "BATCH_SIZE", copyFromFileMaxBatchSize)
				if err != nil {
					return nil, err
				}
				spec.BatchSize = n
				pos = nextPos

			case "HEADER":
				if pos < len(toks) && toks[pos].Kind != TokComma && toks[pos].Kind != TokRParen {
					val := strings.ToLower(unquoteCopyToken(toks[pos]))
					pos++
					switch val {
					case "true", "t", "on", "1":
						spec.HasHeader = true
					case "false", "f", "off", "0":
						spec.HasHeader = false
					default:
						return nil, &SQLStateError{Code: "22023", Message: fmt.Sprintf("treedb/sql: COPY HEADER %q is not a valid boolean", val)}
					}
				} else {
					spec.HasHeader = true
				}

			default:
				return nil, &SQLStateError{Code: "0A000", Message: fmt.Sprintf("treedb/sql: COPY option %q is not supported", optName)}
			}

			if pos < len(toks) && toks[pos].Kind == TokComma {
				pos++
				if pos < len(toks) && toks[pos].Kind == TokRParen {
					return nil, fmt.Errorf("%w: COPY options trailing comma", ErrSyntax)
				}
			} else if pos < len(toks) && toks[pos].Kind != TokRParen {
				return nil, fmt.Errorf("%w: COPY options expected ',' or ')', got %q", ErrSyntax, toks[pos].Raw)
			}
		}
		if pos >= len(toks) || toks[pos].Kind != TokRParen {
			return nil, fmt.Errorf("%w: COPY options missing closing ')'", ErrSyntax)
		}
		pos++
	}

	if pos < len(toks) {
		return nil, fmt.Errorf("%w: unexpected trailing token %q in COPY", ErrSyntax, toks[pos].Raw)
	}
	if len(spec.Columns) > 0 && (spec.Format == collections.IngestFilesFormatJSON || spec.Format == collections.IngestFilesFormatNDJSON || spec.Format == collections.IngestFilesFormatJSONL) {
		return nil, &SQLStateError{
			Code:    "0A000",
			Message: "treedb/sql: COPY FORMAT json does not support an explicit column list",
		}
	}
	return spec, nil
}

func parseCopyPositiveInt(toks []Token, pos int, name string, maxVal int) (int, int, error) {
	if pos >= len(toks) || toks[pos].Kind == TokComma || toks[pos].Kind == TokRParen {
		return 0, pos, fmt.Errorf("%w: COPY %s option missing value", ErrSyntax, name)
	}
	raw := unquoteCopyToken(toks[pos])
	pos++
	if (raw == "-" || raw == "+") && pos < len(toks) && toks[pos].Kind != TokComma && toks[pos].Kind != TokRParen {
		raw += unquoteCopyToken(toks[pos])
		pos++
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, pos, &SQLStateError{Code: "22023", Message: fmt.Sprintf("treedb/sql: COPY %s %q is not a valid integer", name, raw)}
	}
	if n <= 0 || n > maxVal {
		return 0, pos, &SQLStateError{Code: "22023", Message: fmt.Sprintf("treedb/sql: COPY %s must be between 1 and %d, got %d", name, maxVal, n)}
	}
	return n, pos, nil
}

func copyTokenIdent(tok Token) (string, bool) {
	switch tok.Kind {
	case TokQuotedIdent:
		return unquoteCopyToken(tok), true
	case TokIdent:
		return tok.Raw, true
	default:
		// Allow SQL keywords used as unquoted table/column identifiers.
		if len(tok.Raw) > 0 && isCopyIdentStart(tok.Raw[0]) {
			return tok.Raw, true
		}
		return "", false
	}
}

func isCopyIdentStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_'
}

func unquoteCopyToken(tok Token) string {
	switch tok.Kind {
	case TokQuotedIdent:
		if tok.Quote != 0 {
			return unescapeSQLQuote(tok.Raw, tok.Quote)
		}
		return tok.Raw
	case TokString:
		if decoded, err := decodeSQLStringToken(tok); err == nil {
			return decoded
		}
		return tok.Raw
	default:
		return tok.Raw
	}
}

// ValidateCopyFromPattern validates pattern against roots (when non-empty) and
// returns the deterministically sorted list of resolved, allowed file paths.
//
// Security: every canonicalized root is resolved with filepath.EvalSymlinks,
// static prefixes are checked before glob expansion to avoid probing outside
// allowed roots, and every matched file is re-verified with filepath.EvalSymlinks
// and filepath.Rel so neither `../` segments nor symlinks can escape CopyFromRoots.
func ValidateCopyFromPattern(pattern string, roots []string) ([]string, error) {
	pat := strings.TrimSpace(pattern)
	if pat == "" {
		return nil, &SQLStateError{Code: "22023", Message: "treedb/sql: COPY FROM path cannot be empty"}
	}
	if len(roots) == 0 {
		return collections.ExpandIngestFilePatterns([]string{pat})
	}

	canonicalRoots := make([]string, 0, len(roots))
	for _, r := range roots {
		trimmed := strings.TrimSpace(r)
		if trimmed == "" {
			continue
		}
		absRoot, err := filepath.Abs(trimmed)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid root %q: %v", ErrCopyFromPathDenied, r, err)
		}
		realRoot, err := filepath.EvalSymlinks(absRoot)
		if err != nil {
			return nil, fmt.Errorf("%w: root %q cannot be resolved: %v", ErrCopyFromPathDenied, r, err)
		}
		fi, err := os.Stat(realRoot)
		if err != nil || !fi.IsDir() {
			return nil, fmt.Errorf("%w: root %q is not a directory", ErrCopyFromPathDenied, r)
		}
		canonicalRoots = append(canonicalRoots, filepath.Clean(realRoot))
	}
	if len(canonicalRoots) == 0 {
		return nil, fmt.Errorf("%w: no valid roots configured", ErrCopyFromPathDenied)
	}

	// Pre-check static prefix (before any glob metacharacter) so traversal
	// patterns like `/allowed/../../etc/*.conf` are rejected before probing.
	staticPrefix := copyStaticPathPrefix(pat)
	resolvedPrefix, err := resolvePathWithDeepestSymlink(staticPrefix)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCopyFromPathDenied, err)
	}
	if !pathWithinAnyRoot(resolvedPrefix, canonicalRoots) {
		return nil, fmt.Errorf("%w: %q resolves outside allowed roots", ErrCopyFromPathDenied, pat)
	}

	// Expand patterns now that the static prefix is verified.
	files, err := collections.ExpandIngestFilePatterns([]string{pat})
	if err != nil {
		return nil, err
	}

	validated := make([]string, 0, len(files))
	for _, f := range files {
		absPath, absErr := filepath.Abs(f)
		if absErr != nil {
			return nil, fmt.Errorf("%w: %v", ErrCopyFromPathDenied, absErr)
		}
		realPath, symErr := filepath.EvalSymlinks(absPath)
		if symErr != nil {
			return nil, fmt.Errorf("%w: %v", ErrCopyFromPathDenied, symErr)
		}
		realPath = filepath.Clean(realPath)
		if !pathWithinAnyRoot(realPath, canonicalRoots) {
			return nil, fmt.Errorf("%w: %q resolves outside allowed roots", ErrCopyFromPathDenied, f)
		}
		validated = append(validated, realPath)
	}
	return validated, nil
}

func copyStaticPathPrefix(pattern string) string {
	idx := strings.IndexAny(pattern, "*?[")
	if idx < 0 {
		return pattern
	}
	prefix := pattern[:idx]
	if prefix == "" {
		return "."
	}
	// Trim trailing partial filename component after the last separator.
	if sep := strings.LastIndexAny(prefix, `/\`); sep >= 0 {
		if sep == 0 {
			return prefix[:1]
		}
		return prefix[:sep]
	}
	return "."
}

func resolvePathWithDeepestSymlink(p string) (string, error) {
	absPath, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	if realPath, err := filepath.EvalSymlinks(absPath); err == nil {
		return filepath.Clean(realPath), nil
	}
	// Walk up until we find an existing ancestor, resolve its symlinks, then
	// re-append the non-existent suffix so `../` traversal to a missing file
	// is still caught as ErrCopyFromPathDenied.
	cur := filepath.Clean(absPath)
	var suffix []string
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Clean(absPath), nil
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
		if realAnc, err := filepath.EvalSymlinks(cur); err == nil {
			parts := make([]string, 0, len(suffix)+1)
			parts = append(parts, realAnc)
			for i := len(suffix) - 1; i >= 0; i-- {
				parts = append(parts, suffix[i])
			}
			return filepath.Clean(filepath.Join(parts...)), nil
		}
	}
}

func pathWithinAnyRoot(realPath string, canonicalRoots []string) bool {
	for _, root := range canonicalRoots {
		rel, err := filepath.Rel(root, realPath)
		if err != nil {
			continue
		}
		if rel == "." {
			return true
		}
		if rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			return true
		}
	}
	return false
}

// ExecCopyFromFile parses, authorizes, validates, and executes a
// `COPY <table> FROM '<path_or_glob>'` statement against mgr.
func ExecCopyFromFile(ctx context.Context, mgr *collections.CollectionManager, allow bool, roots []string, sqlStr string) (collections.IngestFilesResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return collections.IngestFilesResult{}, err
	}
	if mgr == nil {
		return collections.IngestFilesResult{}, errors.New("treedb/sql: COPY FROM file requires a CollectionManager")
	}
	spec, err := ParseCopyFromFileStatement(sqlStr)
	if err != nil {
		return collections.IngestFilesResult{}, err
	}
	if !allow {
		return collections.IngestFilesResult{}, ErrCopyFromFileDisabled
	}
	tableName := spec.Table
	if !spec.ExplicitSchema {
		if lookup := SessionParamLookupFromContext(ctx); lookup != nil {
			if rawSP, ok := lookup("search_path"); ok {
				sp := parseSearchPathStringList(rawSP)
				if resolved, found := resolveExistingRelation(ctx, mgr, sp, tableName); found {
					tableName = resolved
				} else if !strings.Contains(tableName, ".") && !isReservedInternalCollection(tableName) && !searchPathIncludesPublic(sp) {
					return collections.IngestFilesResult{}, fmt.Errorf("%w: relation %q does not exist", collections.ErrCollectionNotFound, tableName)
				}
			}
		}
	}
	if isReservedInternalCollection(tableName) {
		return collections.IngestFilesResult{}, &SQLStateError{
			Code:    "42501",
			Message: fmt.Sprintf("treedb/sql: cannot COPY into reserved collection %q", tableName),
		}
	}
	files, err := ValidateCopyFromPattern(spec.Pattern, roots)
	if err != nil {
		return collections.IngestFilesResult{}, err
	}
	hasTSV := false
	hasParquet := false
	for _, f := range files {
		lower := strings.ToLower(f)
		// Never strip .gz for .parquet: Parquet files are self-contained containers.
		isParquet := strings.HasSuffix(lower, ".parquet")
		isTSV := !isParquet && strings.HasSuffix(strings.TrimSuffix(lower, ".gz"), ".tsv")
		if isParquet {
			hasParquet = true
		}
		if isTSV {
			hasTSV = true
		}
		if len(spec.Columns) > 0 && spec.Format == collections.IngestFilesFormatAuto && !isTSV && !isParquet {
			return collections.IngestFilesResult{}, &SQLStateError{
				Code:    "0A000",
				Message: "treedb/sql: COPY FORMAT json does not support an explicit column list",
			}
		}
	}
	col, err := mgr.OpenCollection(tableName)
	if err != nil {
		return collections.IngestFilesResult{}, err
	}
	if _, isMV, mvErr := lookupMatView(ctx, mgr, tableName); mvErr != nil {
		return collections.IngestFilesResult{}, mvErr
	} else if isMV {
		return collections.IngestFilesResult{}, &SQLStateError{
			Code:    "0A000",
			Message: fmt.Sprintf("treedb/sql: COPY FROM file is not supported on materialized view %q", tableName),
		}
	}
	if tableHasTriggers(mgr, tableName) {
		return collections.IngestFilesResult{}, &SQLStateError{
			Code:    "0A000",
			Message: fmt.Sprintf("treedb/sql: COPY FROM file is not supported on table %q with triggers", tableName),
		}
	}
	if _, isPart, pErr := lookupPartitionedParent(mgr, tableName); pErr != nil {
		return collections.IngestFilesResult{}, pErr
	} else if isPart {
		return collections.IngestFilesResult{}, &SQLStateError{
			Code:    "0A000",
			Message: fmt.Sprintf("treedb/sql: COPY FROM file is not supported on partitioned parent table %q", tableName),
		}
	}
	meta := col.Meta()
	if meta.Options.RowSchema != nil {
		if len(meta.Options.RowSchema.CheckConstraints) > 0 || len(meta.Options.RowSchema.ForeignKeys) > 0 {
			return collections.IngestFilesResult{}, &SQLStateError{
				Code:    "0A000",
				Message: fmt.Sprintf("treedb/sql: COPY FROM file is not supported on table %q with CHECK or FOREIGN KEY constraints", tableName),
			}
		}
		for _, sc := range meta.Options.RowSchema.Columns {
			if sc.ArrayElementType != "" {
				return collections.IngestFilesResult{}, &SQLStateError{
					Code:    "0A000",
					Message: fmt.Sprintf("treedb/sql: COPY FROM file is not supported on table %q with typed array column %q", tableName, sc.Name),
				}
			}
		}
	}
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, tableName)
	if err != nil {
		return collections.IngestFilesResult{}, err
	}
	if len(enumCols) > 0 {
		return collections.IngestFilesResult{}, &SQLStateError{
			Code:    "0A000",
			Message: fmt.Sprintf("treedb/sql: COPY FROM file is not supported on table %q with enum columns", tableName),
		}
	}
	targetsParquet := spec.Format == collections.IngestFilesFormatParquet || (spec.Format == collections.IngestFilesFormatAuto && hasParquet)
	var tsvCols, parquetCols []string
	if len(spec.Columns) > 0 {
		resolvedParquetCols, colErr := validateCopyFromFileColumns(tableName, meta, spec.Columns, targetsParquet)
		if colErr != nil {
			return collections.IngestFilesResult{}, colErr
		}
		switch spec.Format {
		case collections.IngestFilesFormatParquet:
			parquetCols = resolvedParquetCols
		case collections.IngestFilesFormatTSV:
			tsvCols = spec.Columns
		case collections.IngestFilesFormatAuto:
			if hasParquet {
				parquetCols = resolvedParquetCols
			}
			if hasTSV {
				tsvCols = spec.Columns
			}
		}
	}
	ingestOpts := collections.IngestFilesOptions{
		Format:         spec.Format,
		OnError:        spec.OnError,
		Workers:        spec.Workers,
		BatchSize:      spec.BatchSize,
		TSVColumns:     tsvCols,
		TSVHasHeader:   spec.HasHeader,
		ParquetColumns: parquetCols,
		LiteralPaths:   true,
	}
	res, ingestErr := col.IngestFiles(ctx, files, ingestOpts)
	if res.RowsInserted > 0 && meta.Options.RowSchema != nil {
		reconcileCopySerialHighwater(ctx, mgr, col, tableName, meta.Options.RowSchema)
	}
	if ingestErr != nil && res.RowsInserted > 0 {
		return res, fmt.Errorf("%w (committed %d rows in earlier batches)", ingestErr, res.RowsInserted)
	}
	return res, ingestErr
}

func validateCopyFromFileColumns(tableName string, meta collections.CollectionMeta, cols []string, targetsParquet bool) ([]string, error) {
	seen := make(map[string]struct{}, len(cols))
	for _, colName := range cols {
		if _, dup := seen[colName]; dup {
			return nil, &SQLStateError{
				Code:    "42701",
				Message: fmt.Sprintf("treedb/sql: duplicate column %q in COPY column list for table %q", colName, tableName),
			}
		}
		seen[colName] = struct{}{}
	}

	if schema := meta.Options.RowSchema; schema != nil {
		colIdx := make(map[string]int, len(schema.Columns))
		for i, sc := range schema.Columns {
			colIdx[sc.Name] = i
		}
		provided := make([]bool, len(schema.Columns))
		for _, colName := range cols {
			if si, ok := colIdx[colName]; ok {
				provided[si] = true
			} else if colName != "_id" {
				return nil, &SQLStateError{
					Code:    "42703",
					Message: fmt.Sprintf("treedb/sql: unknown column %q in table %q", colName, tableName),
				}
			}
		}
		for si, sc := range schema.Columns {
			if !provided[si] && !sc.Nullable {
				return nil, &SQLStateError{
					Code:    "23502",
					Message: fmt.Sprintf("treedb/sql: missing required NOT NULL column %q in table %q", sc.Name, tableName),
				}
			}
		}
		return cols, nil
	}

	// Preserve existing TSV admission for document collections with typed-column
	// sidecars (which may include extra JSON fields outside the sidecar schema).
	if !targetsParquet {
		return cols, nil
	}

	if cs := meta.Options.ColumnStore; cs != nil && len(cs.Columns) > 0 {
		allowed := make(map[string]struct{}, len(cs.Columns)+1)
		nameToPath := make(map[string]string, len(cs.Columns))
		allowed["_id"] = struct{}{}
		for _, c := range cs.Columns {
			if c.Name != "" {
				allowed[c.Name] = struct{}{}
			}
			if c.Path != "" {
				allowed[c.Path] = struct{}{}
				if c.Name != "" {
					nameToPath[c.Name] = c.Path
				}
			}
		}
		if meta.Options.DeclaredColumns != nil {
			for _, dc := range *meta.Options.DeclaredColumns {
				if dc != "" {
					allowed[dc] = struct{}{}
				}
			}
		}
		resolved := make([]string, 0, len(cols))
		seenResolved := make(map[string]struct{}, len(cols))
		for _, colName := range cols {
			if _, ok := allowed[colName]; !ok {
				return nil, &SQLStateError{
					Code:    "42703",
					Message: fmt.Sprintf("treedb/sql: unknown column %q in table %q", colName, tableName),
				}
			}
			mapped := colName
			if p, ok := nameToPath[colName]; ok && p != "" {
				mapped = p
			}
			if _, dup := seenResolved[mapped]; dup {
				return nil, &SQLStateError{
					Code:    "42701",
					Message: fmt.Sprintf("treedb/sql: duplicate column %q in COPY column list for table %q", colName, tableName),
				}
			}
			seenResolved[mapped] = struct{}{}
			resolved = append(resolved, mapped)
		}
		for _, c := range cs.Columns {
			if c.Nullable {
				continue
			}
			_, byName := seen[c.Name]
			_, byPath := seen[c.Path]
			if !byName && !byPath {
				return nil, &SQLStateError{
					Code:    "23502",
					Message: fmt.Sprintf("treedb/sql: missing required NOT NULL column %q in table %q", c.Name, tableName),
				}
			}
		}
		return resolved, nil
	}
	return cols, nil
}

// reconcileCopySerialHighwater monotonically advances cached and persisted
// SERIAL counters after COPY commits rows. Uses context.WithoutCancel so rows
// committed before caller cancellation still advance the highwater, and folds
// in loadPersistedSerialValue so a cache miss after restart never regresses
// below a previously persisted sequence value.
func reconcileCopySerialHighwater(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	tableName string,
	schema *collections.RowSchema,
) {
	if mgr == nil || col == nil || schema == nil {
		return
	}
	repairCtx := context.WithoutCancel(ctx)
	dbID := mgr.BackendIdentity()
	for _, sc := range schema.Columns {
		if !sc.AutoIncrement {
			continue
		}
		persisted, _, pErr := loadPersistedSerialValue(mgr, tableName, sc.Name)
		if pErr != nil {
			continue
		}
		maxVal, maxErr := seedSerialColumnMax(repairCtx, mgr, col, tableName, sc.Name)
		if maxErr != nil {
			continue
		}
		highwater := maxVal
		if persisted > highwater {
			highwater = persisted
		}
		key := serialSeqKey{dbID: dbID, table: tableName, column: sc.Name}
		serialSeqMu.Lock()
		if cur, exists := serialSeqMap[key]; exists && cur > highwater {
			highwater = cur
		}
		if highwater > persisted {
			if err := savePersistedSerialValue(mgr, tableName, sc.Name, highwater); err != nil {
				serialSeqMu.Unlock()
				continue
			}
		}
		serialSeqMap[key] = highwater
		serialSeqMu.Unlock()
	}
}

func (c *sqlConn) execCopyFromFile(ctx context.Context, queryStr string, args []driver.NamedValue) (driver.Result, error) {
	if len(args) != 0 {
		return nil, fmt.Errorf("%w: COPY FROM file takes no bound parameters, got %d", ErrSyntax, len(args))
	}
	if c.activeTx != nil || c.inReadOnlyTx {
		return nil, fmt.Errorf("%w: COPY FROM file is not permitted inside a transaction", ErrTransactionsUnsupported)
	}
	ctx = c.withSearchPathSession(ctx)
	res, err := ExecCopyFromFile(ctx, c.connector.mgr, c.connector.cfg.allowCopyFromFile, c.connector.cfg.copyFromRoots, queryStr)
	if err != nil {
		return nil, err
	}
	return driver.RowsAffected(res.RowsInserted), nil
}
