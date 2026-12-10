package sql

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	reservedViewsCollection     = "_treedb_sql_views"
	reservedSequencesCollection = "_treedb_sql_sequences"
)

func isReservedInternalCollection(name string) bool {
	return name == reservedViewsCollection || name == reservedMatViewsCollection || name == reservedSequencesCollection || name == reservedCommentsCollection || name == reservedFunctionsCollection || name == reservedPartitionsCollection || name == reservedTypesCollection || name == reservedSchemasCollection || name == reservedTriggersCollection
}

var alterTempSeq atomic.Uint64

type tableLockKey struct {
	dbID  any
	table string
}

func makeTableLockKey(mgr *collections.CollectionManager, table string) tableLockKey {
	return tableLockKey{
		dbID:  mgr.BackendIdentity(),
		table: table,
	}
}

type ctxRWMutex struct {
	mu             sync.Mutex
	readers        int
	writer         bool
	waitingWriters int
	notify         chan struct{}
}

func (m *ctxRWMutex) ensureNotifyLocked() chan struct{} {
	if m.notify == nil {
		m.notify = make(chan struct{})
	}
	return m.notify
}

func (m *ctxRWMutex) broadcastLocked() {
	if m.notify != nil {
		close(m.notify)
		m.notify = nil
	}
}

func (m *ctxRWMutex) lock(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	if !m.writer && m.readers == 0 {
		if err := ctx.Err(); err != nil {
			m.mu.Unlock()
			return err
		}
		m.writer = true
		m.mu.Unlock()
		return nil
	}
	m.waitingWriters++
	for {
		if !m.writer && m.readers == 0 {
			if err := ctx.Err(); err != nil {
				m.waitingWriters--
				m.broadcastLocked()
				m.mu.Unlock()
				return err
			}
			m.waitingWriters--
			m.writer = true
			m.mu.Unlock()
			return nil
		}
		ch := m.ensureNotifyLocked()
		m.mu.Unlock()
		select {
		case <-ctx.Done():
			m.mu.Lock()
			m.waitingWriters--
			m.broadcastLocked()
			m.mu.Unlock()
			return ctx.Err()
		case <-ch:
			m.mu.Lock()
			if err := ctx.Err(); err != nil {
				m.waitingWriters--
				m.broadcastLocked()
				m.mu.Unlock()
				return err
			}
		}
	}
}

func (m *ctxRWMutex) rlock(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	for {
		if !m.writer && m.waitingWriters == 0 {
			if err := ctx.Err(); err != nil {
				m.mu.Unlock()
				return err
			}
			m.readers++
			m.mu.Unlock()
			return nil
		}
		ch := m.ensureNotifyLocked()
		m.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
			m.mu.Lock()
			if err := ctx.Err(); err != nil {
				m.mu.Unlock()
				return err
			}
		}
	}
}

func (m *ctxRWMutex) unlock() {
	m.mu.Lock()
	m.writer = false
	m.broadcastLocked()
	m.mu.Unlock()
}

func (m *ctxRWMutex) runlock() {
	m.mu.Lock()
	m.readers--
	if m.readers == 0 {
		m.broadcastLocked()
	}
	m.mu.Unlock()
}

type tableLockEntry struct {
	mu   ctxRWMutex
	refs int
}

var (
	sqlTableLockMu sync.Mutex
	sqlTableLocks  = make(map[tableLockKey]*tableLockEntry)

	tempTableOwnerMu sync.Mutex
	tempTableOwners  = make(map[tableLockKey]uint64)
	nextTempOwnerSeq atomic.Uint64
)

func acquireTableLock(ctx context.Context, mgr *collections.CollectionManager, table string, exclusive bool) (func(), error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if mgr == nil || table == "" {
		return func() {}, nil
	}
	key := makeTableLockKey(mgr, table)
	sqlTableLockMu.Lock()
	entry := sqlTableLocks[key]
	if entry == nil {
		entry = &tableLockEntry{}
		sqlTableLocks[key] = entry
	}
	entry.refs++
	sqlTableLockMu.Unlock()

	var lockErr error
	if exclusive {
		lockErr = entry.mu.lock(ctx)
	} else {
		lockErr = entry.mu.rlock(ctx)
	}
	if lockErr != nil {
		sqlTableLockMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(sqlTableLocks, key)
		}
		sqlTableLockMu.Unlock()
		return nil, lockErr
	}
	return func() {
		if exclusive {
			entry.mu.unlock()
		} else {
			entry.mu.runlock()
		}
		sqlTableLockMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(sqlTableLocks, key)
		}
		sqlTableLockMu.Unlock()
	}, nil
}

func acquireTableReadLock(ctx context.Context, mgr *collections.CollectionManager, table string) (func(), error) {
	return acquireTableLock(ctx, mgr, table, false)
}

func acquireTableWriteLock(ctx context.Context, mgr *collections.CollectionManager, table string) (func(), error) {
	return acquireTableLock(ctx, mgr, table, true)
}

// TableInfo describes one table returned by SHOW TABLES.
type TableInfo struct {
	Name              string
	Engine            collections.CollectionEngine
	PrimaryLayout     collections.PrimaryStorageLayout
	DocumentFormat    collections.DocumentFormat
	HasColumnSidecars bool
	IndexCount        int64
}

type mappedSQLColumnType struct {
	rowType       collections.RowColumnType
	colType       collections.ColumnStoreValueType
	isJSON        bool
	isVector      bool
	arrayElemType string
}

func mapSQLColumnType(col ColumnDef) (mappedSQLColumnType, error) {
	if base, isArray := parseArrayColumnTypeName(col.TypeName); isArray {
		elemType, ok := normalizeArrayElementType(base)
		if !ok {
			return mappedSQLColumnType{}, fmt.Errorf("%w: unsupported array column type %q for column %q", ErrUnsupportedSQL, col.TypeName, col.Name)
		}
		return mappedSQLColumnType{
			rowType:       collections.RowColJSON,
			isJSON:        true,
			arrayElemType: elemType,
		}, nil
	}
	switch strings.ToUpper(strings.TrimSpace(col.TypeName)) {
	case "BIGINT", "INT8", "INT64", "INT", "INTEGER", "INT4", "SMALLINT", "INT2",
		"SERIAL", "SMALLSERIAL", "BIGSERIAL", "SERIAL2", "SERIAL4", "SERIAL8", "OID":
		return mappedSQLColumnType{
			rowType: collections.RowColInt64,
			colType: collections.ColumnStoreValueInt64,
		}, nil
	case "UBIGINT", "UINT64", "UINT", "UINT32":
		return mappedSQLColumnType{
			rowType: collections.RowColUint64,
			colType: collections.ColumnStoreValueUint64,
		}, nil
	case "DOUBLE", "DOUBLE PRECISION", "FLOAT8", "FLOAT64", "FLOAT", "REAL", "FLOAT4",
		"NUMERIC", "DECIMAL":
		return mappedSQLColumnType{
			rowType: collections.RowColFloat64,
			colType: collections.ColumnStoreValueDouble,
		}, nil
	case "BOOL", "BOOLEAN":
		return mappedSQLColumnType{
			rowType: collections.RowColBool,
			colType: collections.ColumnStoreValueBool,
		}, nil
	case "TEXT", "STRING", "VARCHAR", "CHAR", "NAME", "DATE", "TIMESTAMP", "TIMESTAMPTZ",
		"INTERVAL", "INET", "CIDR", "MACADDR", "MACADDR8", "BIT", "VARBIT", "BIT VARYING", "TIMETZ", "MONEY", "REGCLASS", "REGTYPE", "REGPROC", "JSONPATH",
		"TSVECTOR", "TSQUERY", "REGCONFIG":
		return mappedSQLColumnType{
			rowType: collections.RowColString,
			colType: collections.ColumnStoreValueString,
		}, nil
	case "BYTEA", "BYTES", "BLOB", "BINARY", "VARBINARY":
		return mappedSQLColumnType{
			rowType: collections.RowColBytes,
			colType: collections.ColumnStoreValueBytes,
		}, nil
	case "JSON", "JSONB":
		return mappedSQLColumnType{
			rowType: collections.RowColJSON,
			isJSON:  true,
		}, nil
	case "VECTOR":
		return mappedSQLColumnType{
			rowType:  collections.RowColFloat32Vector,
			colType:  collections.ColumnStoreValueFloat32Vector,
			isVector: true,
		}, nil
	default:
		return mappedSQLColumnType{}, fmt.Errorf("treedb/sql: unsupported column type %q for column %q", col.TypeName, col.Name)
	}
}

func parseDDLDocumentFormat(raw string) (collections.DocumentFormat, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "template-v1", "template_v1":
		return collections.DocumentFormatTemplateV1, nil
	case "json":
		return collections.DocumentFormatJSON, nil
	case "bson":
		return collections.DocumentFormatBSON, nil
	default:
		return "", fmt.Errorf("treedb/sql: unsupported document_format %q (expected template-v1, json, or bson)", raw)
	}
}

func parseDDLRetainedPayload(raw string) (collections.ColumnRetainedPayloadPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "none":
		return collections.ColumnRetainedPayloadNone, nil
	case "non-column", "non_column":
		return collections.ColumnRetainedPayloadNonColumn, nil
	case "full":
		return collections.ColumnRetainedPayloadFull, nil
	default:
		return "", fmt.Errorf("treedb/sql: unsupported retained_payload %q (expected none, non-column, or full)", raw)
	}
}

func parseDDLProfileSupport(raw string) (collections.ColumnStoreProfileSupport, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "durable-only", "durable_only":
		return collections.ColumnStoreProfileDurableOnly, nil
	case "benchmark-relaxed", "benchmark_relaxed":
		return collections.ColumnStoreProfileBenchmarkRelaxed, nil
	default:
		return "", fmt.Errorf("treedb/sql: unsupported profile_support %q (expected durable-only or benchmark-relaxed)", raw)
	}
}

func parseDDLVectorMetric(raw string) (collections.VectorMetric, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "cosine":
		return collections.VectorMetricCosine, nil
	case "l2", "euclidean":
		return collections.VectorMetricL2, nil
	case "ip", "inner_product", "dot":
		return collections.VectorMetricInnerProduct, nil
	default:
		return 0, fmt.Errorf("treedb/sql: unsupported vector metric %q (expected cosine, l2, dot, or inner_product)", raw)
	}
}

func parseDDLVectorRepresentation(raw string) (collections.VectorIndexRepresentation, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "legacy":
		return "", nil
	case string(collections.VectorIndexRepresentationCosineNormalizedF32V1):
		return collections.VectorIndexRepresentationCosineNormalizedF32V1, nil
	default:
		return "", fmt.Errorf("treedb/sql: unsupported vector_representation %q (expected legacy or cosine_normalized_f32_v1)", raw)
	}
}

func parseDDLVectorQuantizationOption(opt DDLOption) ([]collections.QuantizedVectorIndexDefinition, error) {
	var rawTokens []string
	if opt.IsList {
		rawTokens = opt.List
	} else {
		rawTokens = strings.Split(opt.Value, ",")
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
		case "fp8_e4m3", "fp8":
			name = "fp8_e4m3"
			codec = "fp8_e4m3"
		case "sq4":
			name = "sq4"
			codec = "sq4"
		case "rabitq_1bit_fastscan", "fastscan", "rabitq_fastscan":
			name = "rabitq_1bit_fastscan"
			codec = "rabitq_1bit_fastscan"
		default:
			return nil, fmt.Errorf("treedb/sql: unsupported vector quantization codec %q (expected none, scalar_u8, fp8_e4m3, sq4, float16, bfloat16, rabitq_1bit, rabitq_1bit_fastscan, or brq_1bit)", part)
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

func parseDDLBool(key, raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true", "1", "yes":
		return true, nil
	case "false", "0", "no":
		return false, nil
	default:
		return false, fmt.Errorf("treedb/sql: option %q requires a boolean value, got %q", key, raw)
	}
}

func parseDDLPositiveInt(key, raw string) (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("treedb/sql: option %q requires a positive integer, got %q", key, raw)
	}
	return n, nil
}

func parseDDLNonNegativeInt64(key, raw string) (int64, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("treedb/sql: option %q requires a non-negative integer, got %q", key, raw)
	}
	return n, nil
}

func parseDDLSortKey(opt DDLOption) ([]collections.ColumnSortKey, error) {
	var out []collections.ColumnSortKey
	if opt.IsList {
		for i, item := range opt.List {
			col := strings.TrimSpace(item)
			if col == "" {
				return nil, fmt.Errorf("treedb/sql: sort_key entry cannot be empty")
			}
			dir := collections.ColumnSortAscending
			if i < len(opt.Dirs) && opt.Dirs[i] == DDLListDirDesc {
				dir = collections.ColumnSortDescending
			}
			out = append(out, collections.ColumnSortKey{Column: col, Direction: dir})
		}
		return out, nil
	}
	raw := strings.TrimSpace(opt.Value)
	if raw == "" {
		return nil, fmt.Errorf("treedb/sql: sort_key cannot be empty")
	}
	parts := strings.Split(raw, ",")
	for _, part := range parts {
		fields := strings.Fields(part)
		if len(fields) == 0 || len(fields) > 2 {
			return nil, fmt.Errorf("treedb/sql: invalid sort_key entry %q", strings.TrimSpace(part))
		}
		dir := collections.ColumnSortAscending
		if len(fields) == 2 {
			switch strings.ToUpper(fields[1]) {
			case "ASC":
				dir = collections.ColumnSortAscending
			case "DESC":
				dir = collections.ColumnSortDescending
			default:
				return nil, fmt.Errorf("treedb/sql: invalid sort_key direction %q", fields[1])
			}
		}
		out = append(out, collections.ColumnSortKey{Column: fields[0], Direction: dir})
	}
	return out, nil
}

func parseDDLColumnNameList(opt DDLOption) ([]string, error) {
	var items []string
	if opt.IsList {
		for i, item := range opt.List {
			if i < len(opt.Dirs) && opt.Dirs[i] != DDLListDirNone {
				return nil, fmt.Errorf("treedb/sql: option %q does not accept sort directions", opt.Key)
			}
			col := strings.TrimSpace(item)
			if col == "" {
				return nil, fmt.Errorf("treedb/sql: option %q contains empty column name", opt.Key)
			}
			items = append(items, col)
		}
	} else {
		raw := strings.TrimSpace(opt.Value)
		if raw == "" {
			return nil, fmt.Errorf("treedb/sql: option %q cannot be empty", opt.Key)
		}
		for _, part := range strings.Split(raw, ",") {
			col := strings.TrimSpace(part)
			if col == "" {
				return nil, fmt.Errorf("treedb/sql: option %q contains empty column name", opt.Key)
			}
			items = append(items, col)
		}
	}
	seen := make(map[string]struct{}, len(items))
	for _, col := range items {
		if _, dup := seen[col]; dup {
			return nil, fmt.Errorf("treedb/sql: option %q has duplicate column %q", opt.Key, col)
		}
		seen[col] = struct{}{}
	}
	return items, nil
}

func tableExists(mgr *collections.CollectionManager, name string) (bool, error) {
	if _, err := mgr.OpenCollection(name); err == nil {
		return true, nil
	} else if errors.Is(err, collections.ErrCollectionNotFound) {
		return false, nil
	}
	metas, err := mgr.ListCollections()
	if err != nil {
		return false, err
	}
	for _, m := range metas {
		if m.Name == name {
			return true, nil
		}
	}
	return false, nil
}

// ExecCreateTable executes a parsed CREATE TABLE statement against mgr.
func ExecCreateTable(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt) error {
	if stmt != nil && stmt.Temporary {
		return fmt.Errorf("%w: CREATE TEMP TABLE requires a session-backed database/sql connection rather than ExecCreateTable", ErrUnsupportedSQL)
	}
	if stmt != nil && stmt.AsSelect != nil {
		if stmt.NumParam > 0 {
			return fmt.Errorf("%w: CREATE TABLE ... AS SELECT with parameters requires ExecContext", ErrSyntax)
		}
		_, err := execCreateTableAsSelect(ctx, mgr, stmt, nil, collections.DocumentFormatJSON, query.QueryOptions{}, nil)
		return err
	}
	return execCreateTable(ctx, mgr, stmt, nil)
}

func execCreateTable(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt, tempOwnerOut *uint64) error {
	return execCreateTableWithCreated(ctx, mgr, stmt, tempOwnerOut, nil)
}

func execCreateTableWithCreated(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt, tempOwnerOut *uint64, createdOut *bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil CREATE TABLE statement", ErrSyntax)
	}
	if err := collections.ValidateCollectionName(stmt.Name); err != nil {
		return err
	}
	if isReservedInternalCollection(stmt.Name) {
		return fmt.Errorf("treedb/sql: table name %q is reserved for internal SQL views", stmt.Name)
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
	if err != nil {
		return err
	}
	defer unlock()
	return execCreateTableWithCreatedLocked(ctx, mgr, stmt, tempOwnerOut, createdOut, false)
}

func execCreateTableWithCreatedLocked(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt, tempOwnerOut *uint64, createdOut *bool, allowDocDeclaredID bool) error {
	// For CREATE TABLE IF NOT EXISTS ... (LIKE ...), short-circuit before
	// expanding LIKE sources if the destination table already exists (e.g.
	// when the original LIKE source has since been dropped).
	if stmt.IfNotExists && len(stmt.Likes) > 0 {
		exists, err := tableExists(mgr, stmt.Name)
		if err != nil {
			return err
		}
		if exists {
			return nil
		}
	}

	meta, engine, err := buildCreateTableMeta(ctx, mgr, stmt, allowDocDeclaredID)
	if err != nil {
		return err
	}
	opts := meta.Options

	// If IF NOT EXISTS was requested and the table already exists, return no-op.
	if stmt.IfNotExists {
		exists, err := tableExists(mgr, stmt.Name)
		if err != nil {
			return err
		}
		if exists {
			return nil
		}
	}

	createdMeta, existed, err := mgr.CreateCollectionWithStatus(meta)
	if err != nil {
		return err
	}
	if existed {
		if stmt.IfNotExists {
			return nil
		}
		return fmt.Errorf("treedb/sql: table %q already exists", stmt.Name)
	}

	// Fail closed if a typed-column or hybrid table was created on a DB without
	// Command WAL v1 + durable mode, rolling back the newly created catalog entry.
	needsTypedColumnWAL := opts.ColumnSidecars != nil
	if !needsTypedColumnWAL && createdMeta != nil {
		if layout, layoutErr := collections.ResolveTypedStorageLayout(*createdMeta); layoutErr == nil && layout.Enabled {
			needsTypedColumnWAL = true
		}
	}
	if needsTypedColumnWAL {
		col, preErr := mgr.OpenCollection(stmt.Name)
		if preErr == nil {
			preErr = col.PreflightCommandWALMutation(collections.ColumnPublishOperationInsert)
		}
		if preErr != nil {
			_, _ = mgr.DropCollection(stmt.Name)
			return fmt.Errorf("treedb/sql: CREATE TABLE %q ENGINE = %s requires Command WAL v1 on a durable backend: %w", stmt.Name, engine, preErr)
		}
	}

	if err := recordCreateTableUserTypes(ctx, mgr, stmt); err != nil {
		return err
	}
	if stmt.PartitionBy != nil || stmt.PartitionOf != nil {
		if err := persistCreateTablePartitionMeta(ctx, mgr, stmt); err != nil {
			_, _ = mgr.DropCollection(stmt.Name)
			return err
		}
	}

	key := makeTableLockKey(mgr, stmt.Name)
	tempTableOwnerMu.Lock()
	if stmt.Temporary && tempOwnerOut != nil {
		token := nextTempOwnerSeq.Add(1)
		tempTableOwners[key] = token
		*tempOwnerOut = token
	} else {
		delete(tempTableOwners, key)
	}
	tempTableOwnerMu.Unlock()
	if createdOut != nil {
		*createdOut = true
	}
	return nil
}

func buildCreateTableMeta(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateTableStmt, allowDocDeclaredID bool) (collections.CollectionMeta, collections.CollectionEngine, error) {
	return buildCreateTableMetaWithTx(ctx, mgr, nil, stmt, allowDocDeclaredID)
}

func buildCreateTableMetaWithTx(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction, stmt *CreateTableStmt, allowDocDeclaredID bool) (collections.CollectionMeta, collections.CollectionEngine, error) {
	return buildCreateTableMetaWithTxAndCatalog(ctx, mgr, tx, stmt, allowDocDeclaredID, nil)
}

func buildCreateTableMetaWithTxAndCatalog(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stmt *CreateTableStmt,
	allowDocDeclaredID bool,
	listCatalogMetas func() ([]collections.CollectionMeta, error),
) (collections.CollectionMeta, collections.CollectionEngine, error) {
	var (
		outMeta collections.CollectionMeta
		outEng  collections.CollectionEngine
	)
	err := func() error {
		if _, isView, err := lookupView(ctx, mgr, stmt.Name); err != nil {
			return err
		} else if isView {
			return fmt.Errorf("treedb/sql: cannot create table %q: a view with the same name already exists", stmt.Name)
		}
		if tx != nil && (stmt.PartitionBy != nil || stmt.PartitionOf != nil) {
			return fmt.Errorf("%w: partitioned table DDL is not supported inside a transaction", ErrTransactionsUnsupported)
		}
		if stmt.PartitionOf != nil {
			effStmt, err := preparePartitionOfStmt(mgr, stmt)
			if err != nil {
				return err
			}
			stmt = effStmt
		}

		var (
			copiedIndexes       []collections.IndexDefinition
			copiedTextIndexes   []collections.TextIndexDefinition
			copiedVectorIndexes []collections.VectorIndexDefinition
		)
		if len(stmt.Likes) > 0 {
			var err error
			stmt, copiedIndexes, copiedTextIndexes, copiedVectorIndexes, err = expandCreateTableLikes(ctx, mgr, tx, stmt, listCatalogMetas)
			if err != nil {
				return err
			}
		}

		// Resolve collection engine preset.
		var engine collections.CollectionEngine
		if stmt.HasEngine {
			parsed, err := parseSQLCreateTableEngine(stmt.Engine)
			if err != nil {
				return err
			}
			engine = parsed
		} else if len(stmt.Columns) > 0 {
			engine = collections.EngineRow
		} else {
			engine = collections.EngineDocument
		}

		// Parse and validate WITH (...) options fail-closed.
		var (
			cfg                     collections.EnginePresetConfig
			columnFilter            []string
			hasColumnFilter         bool
			vectorField             string
			hasVectorField          bool
			vectorDim               int
			hasVectorDim            bool
			vectorMetric            collections.VectorMetric
			hasVectorMetric         bool
			vectorQuantized         []collections.QuantizedVectorIndexDefinition
			hasVectorQuant          bool
			vectorM                 int
			hasVectorM              bool
			vectorEfConstruction    int
			hasVectorEfConstruction bool
			vectorEfSearch          int
			hasVectorEfSearch       bool
			vectorRepresentation    collections.VectorIndexRepresentation
			hasVectorRepresentation bool
		)
		for _, opt := range stmt.Options {
			switch opt.Key {
			case "document_format":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				f, err := parseDDLDocumentFormat(opt.Value)
				if err != nil {
					return err
				}
				cfg.DocumentFormat = f
			case "sort_key":
				sk, err := parseDDLSortKey(opt)
				if err != nil {
					return err
				}
				cfg.SortKey = sk
			case "retained_payload":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				rp, err := parseDDLRetainedPayload(opt.Value)
				if err != nil {
					return err
				}
				cfg.RetainedPayload = rp
			case "columns":
				cols, err := parseDDLColumnNameList(opt)
				if err != nil {
					return err
				}
				columnFilter = cols
				hasColumnFilter = true
			case "profile_support":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				ps, err := parseDDLProfileSupport(opt.Value)
				if err != nil {
					return err
				}
				cfg.ProfileSupport = ps
			case "omit_primary_key_index":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineColumn {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = column", opt.Key)
				}
				switch strings.ToLower(strings.TrimSpace(opt.Value)) {
				case "true", "1", "yes", "on":
					cfg.OmitPrimaryKeyIndex = true
				case "false", "0", "no", "off":
					cfg.OmitPrimaryKeyIndex = false
				default:
					return fmt.Errorf("treedb/sql: option %q expects boolean true/false, got %q", opt.Key, opt.Value)
				}
			case "vector_field":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				vf := strings.TrimSpace(opt.Value)
				if vf == "" {
					return fmt.Errorf("treedb/sql: option %q cannot be empty", opt.Key)
				}
				vectorField = vf
				hasVectorField = true
			case "vector_dim":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				dim, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				vectorDim = dim
				hasVectorDim = true
			case "metric":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				m, err := parseDDLVectorMetric(opt.Value)
				if err != nil {
					return err
				}
				vectorMetric = m
				hasVectorMetric = true
			case "quantization", "quantized", "vector_quant":
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				qDefs, err := parseDDLVectorQuantizationOption(opt)
				if err != nil {
					return err
				}
				vectorQuantized = qDefs
				hasVectorQuant = true
			case "m":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				mVal, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				vectorM = mVal
				hasVectorM = true
			case "ef_construction":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				efVal, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				vectorEfConstruction = efVal
				hasVectorEfConstruction = true
			case "ef_search":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				efVal, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				vectorEfSearch = efVal
				hasVectorEfSearch = true
			case "vector_representation":
				if opt.IsList {
					return fmt.Errorf("treedb/sql: option %q does not accept a list", opt.Key)
				}
				if engine != collections.EngineVector {
					return fmt.Errorf("treedb/sql: CREATE TABLE option %q is only valid for ENGINE = vector", opt.Key)
				}
				rep, err := parseDDLVectorRepresentation(opt.Value)
				if err != nil {
					return err
				}
				vectorRepresentation = rep
				hasVectorRepresentation = true
			default:
				return fmt.Errorf("treedb/sql: unsupported CREATE TABLE option %q", opt.Key)
			}
		}

		// Validate declared columns & map SQL types fail-closed.
		mappedCols := make([]mappedSQLColumnType, len(stmt.Columns))
		colIdxByName := make(map[string]int, len(stmt.Columns))
		var (
			hasPrimaryKey bool
			pkColName     string
		)
		for i, col := range stmt.Columns {
			if col.Name == "_doc" || col.Name == "_score" {
				return fmt.Errorf("treedb/sql: column name %q is reserved for a query virtual column", col.Name)
			}
			if col.Name == "" {
				return fmt.Errorf("treedb/sql: column name cannot be empty in CREATE TABLE %q", stmt.Name)
			}
			if strings.ContainsAny(col.Name, ".\\\x00") {
				return fmt.Errorf("treedb/sql: column name %q cannot contain '.', '\\', or NUL characters", col.Name)
			}
			if _, dup := colIdxByName[col.Name]; dup {
				return fmt.Errorf("treedb/sql: duplicate column %q in CREATE TABLE %q", col.Name, stmt.Name)
			}
			colIdxByName[col.Name] = i
			mc, err := mapSQLColumnTypeWithMgr(mgr, col)
			if err != nil {
				return err
			}
			if col.Name == "_id" && (mc.rowType != collections.RowColString || mc.isJSON || mc.isVector) {
				return fmt.Errorf("treedb/sql: declared column %q must have type TEXT (got %s)", col.Name, col.TypeName)
			}
			if col.PrimaryKey {
				if mc.isJSON || mc.isVector {
					return fmt.Errorf("treedb/sql: PRIMARY KEY is not supported on %s column %q", col.TypeName, col.Name)
				}
				if hasPrimaryKey {
					return fmt.Errorf("treedb/sql: multiple PRIMARY KEY columns (%q and %q) are not supported", pkColName, col.Name)
				}
				hasPrimaryKey = true
				pkColName = col.Name
			}
			mappedCols[i] = mc
		}

		if _, hasDeclaredID := colIdxByName["_id"]; hasDeclaredID && hasPrimaryKey && pkColName != "_id" {
			return fmt.Errorf("treedb/sql: declared column \"_id\" cannot be combined with separate PRIMARY KEY column %q", pkColName)
		}
		if err := validatePartitionBySpec(stmt.PartitionBy, stmt.Columns, mappedCols, colIdxByName, hasPrimaryKey, pkColName); err != nil {
			return err
		}
		if err := validateCreateTableOrderBy(stmt, engine, colIdxByName, mappedCols); err != nil {
			return err
		}

		buildRowSchema := func() *collections.RowSchema {
			if len(stmt.Columns) == 0 {
				return nil
			}
			cols := make([]collections.RowColumnDef, len(stmt.Columns))
			for i, col := range stmt.Columns {
				cols[i] = collections.RowColumnDef{
					Name:             col.Name,
					Type:             mappedCols[i].rowType,
					Nullable:         col.Nullable,
					PrimaryKey:       col.PrimaryKey,
					AutoIncrement:    col.AutoIncrement,
					ArrayElementType: mappedCols[i].arrayElemType,
					GeneratedExpr:    col.GeneratedExpr,
				}
			}
			return &collections.RowSchema{
				Columns:              cols,
				OrderedPrimaryKeyIDs: hasPrimaryKey && pkColName != "_id",
			}
		}

		usedVectorDim := false
		buildTypedColumn := func(idx int) (collections.ColumnStoreColumn, error) {
			col := stmt.Columns[idx]
			mc := mappedCols[idx]
			if mc.isJSON {
				return collections.ColumnStoreColumn{}, fmt.Errorf("treedb/sql: column %q of type %s cannot be stored in typed column storage", col.Name, col.TypeName)
			}
			out := collections.ColumnStoreColumn{
				Name:      col.Name,
				Path:      col.Name,
				ValueType: mc.colType,
				Nullable:  col.Nullable,
			}
			if mc.colType == collections.ColumnStoreValueString {
				out.Dictionary = true
			}
			if mc.colType == collections.ColumnStoreValueBytes || ((engine == collections.EngineColumn || engine == collections.EngineHybrid) && collections.ColumnarProjectedScanSupportsType(mc.colType) && !(col.Nullable && mc.colType == collections.ColumnStoreValueUint64)) {
				out.Owner = collections.TypedStorageOwnerColumnPart
			}
			if mc.isVector {
				dim := col.VectorDims
				if hasVectorDim {
					usedVectorDim = true
				}
				if dim > 0 && hasVectorDim && dim != vectorDim {
					return collections.ColumnStoreColumn{}, fmt.Errorf("treedb/sql: column %q dimension %d conflicts with WITH vector_dim=%d", col.Name, dim, vectorDim)
				}
				if dim == 0 {
					dim = vectorDim
				}
				if dim <= 0 {
					return collections.ColumnStoreColumn{}, fmt.Errorf("treedb/sql: VECTOR column %q requires positive dimension (e.g. VECTOR(128)) or WITH (vector_dim = N)", col.Name)
				}
				out.VectorDims = dim
				if !col.Nullable {
					out.Owner = collections.TypedStorageOwnerColumnPart
				}
			}
			return out, nil
		}

		var initialVectorIndexes []collections.VectorIndexDefinition

		switch engine {
		case collections.EngineDocument:
			if hasPrimaryKey {
				return fmt.Errorf("treedb/sql: PRIMARY KEY column %q is not supported on ENGINE = document", pkColName)
			}
			for _, col := range stmt.Columns {
				if col.AutoIncrement {
					return fmt.Errorf("treedb/sql: SERIAL/auto-increment constraint on column %q is not supported on ENGINE = document (use ENGINE = row or template_v1 ENGINE = hybrid)", col.Name)
				}
				if !col.Nullable {
					return fmt.Errorf("treedb/sql: NOT NULL constraint on column %q is not supported on ENGINE = document (use ENGINE = row or template_v1 ENGINE = hybrid)", col.Name)
				}
			}
			if hasColumnFilter {
				return fmt.Errorf("treedb/sql: CREATE TABLE option \"columns\" is not supported for ENGINE = document")
			}

		case collections.EngineRow:
			if hasColumnFilter {
				return fmt.Errorf("treedb/sql: CREATE TABLE option \"columns\" is not supported for ENGINE = row")
			}
			for i, col := range stmt.Columns {
				if mappedCols[i].isVector && col.VectorDims > 0 {
					return fmt.Errorf("%w: fixed-dimension VECTOR(%d) on column %q is not supported by ENGINE = row (use unbounded VECTOR, or ENGINE = hybrid/column/vector)", ErrUnsupportedSQL, col.VectorDims, col.Name)
				}
			}
			if len(stmt.Columns) > 0 {
				cfg.RowSchema = buildRowSchema()
			}

		case collections.EngineColumn:
			if hasPrimaryKey {
				return fmt.Errorf("treedb/sql: PRIMARY KEY column %q is not supported on ENGINE = column", pkColName)
			}
			for _, col := range stmt.Columns {
				if col.AutoIncrement {
					return fmt.Errorf("treedb/sql: SERIAL/auto-increment constraint on column %q is not supported on ENGINE = column (use ENGINE = row or template_v1 ENGINE = hybrid)", col.Name)
				}
			}
			if len(stmt.Columns) > 0 {
				var indices []int
				if hasColumnFilter {
					projected := make(map[string]struct{}, len(columnFilter))
					for _, name := range columnFilter {
						idx, ok := colIdxByName[name]
						if !ok {
							return fmt.Errorf("treedb/sql: WITH columns references undeclared column %q", name)
						}
						indices = append(indices, idx)
						projected[name] = struct{}{}
					}
					for i, col := range stmt.Columns {
						if mappedCols[i].isVector && col.VectorDims > 0 {
							if _, ok := projected[col.Name]; !ok {
								return fmt.Errorf("%w: fixed-dimension VECTOR(%d) column %q must be included in WITH (columns = ...) on ENGINE = column (or use unbounded VECTOR)", ErrUnsupportedSQL, col.VectorDims, col.Name)
							}
						}
					}
				} else {
					indices = make([]int, len(stmt.Columns))
					for i := range stmt.Columns {
						indices[i] = i
					}
				}
				cfg.Columns = make([]collections.ColumnStoreColumn, 0, len(indices))
				for _, idx := range indices {
					c, err := buildTypedColumn(idx)
					if err != nil {
						return err
					}
					cfg.Columns = append(cfg.Columns, c)
				}
			} else if hasColumnFilter {
				return fmt.Errorf("treedb/sql: WITH columns requires table column definitions")
			}

		case collections.EngineHybrid:
			if len(stmt.Columns) > 0 {
				if cfg.DocumentFormat == "" || cfg.DocumentFormat == collections.DocumentFormatTemplateV1 {
					cfg.RowSchema = buildRowSchema()
				} else {
					if hasPrimaryKey {
						return fmt.Errorf("treedb/sql: PRIMARY KEY column %q on ENGINE = hybrid requires document_format = 'template-v1' (got %q)", pkColName, cfg.DocumentFormat)
					}
					for _, col := range stmt.Columns {
						if col.AutoIncrement {
							return fmt.Errorf("treedb/sql: SERIAL/auto-increment column %q on ENGINE = hybrid requires document_format = 'template-v1' (got %q)", col.Name, cfg.DocumentFormat)
						}
					}
				}
				var indices []int
				if hasColumnFilter {
					projected := make(map[string]struct{}, len(columnFilter))
					for _, name := range columnFilter {
						idx, ok := colIdxByName[name]
						if !ok {
							return fmt.Errorf("treedb/sql: WITH columns references undeclared column %q", name)
						}
						indices = append(indices, idx)
						projected[name] = struct{}{}
					}
					for i, col := range stmt.Columns {
						if mappedCols[i].isVector && col.VectorDims > 0 {
							if _, ok := projected[col.Name]; !ok {
								return fmt.Errorf("%w: fixed-dimension VECTOR(%d) column %q must be included in WITH (columns = ...) on ENGINE = hybrid (or use unbounded VECTOR)", ErrUnsupportedSQL, col.VectorDims, col.Name)
							}
						}
					}
				} else {
					for i := range stmt.Columns {
						if !mappedCols[i].isJSON {
							indices = append(indices, i)
						}
					}
				}
				cfg.Columns = make([]collections.ColumnStoreColumn, 0, len(indices))
				for _, idx := range indices {
					c, err := buildTypedColumn(idx)
					if err != nil {
						return err
					}
					cfg.Columns = append(cfg.Columns, c)
				}
			} else if hasColumnFilter {
				return fmt.Errorf("treedb/sql: WITH columns requires table column definitions")
			}

		case collections.EngineVector:
			if hasPrimaryKey {
				return fmt.Errorf("treedb/sql: PRIMARY KEY column %q is not supported on ENGINE = vector", pkColName)
			}
			for _, col := range stmt.Columns {
				if col.AutoIncrement {
					return fmt.Errorf("treedb/sql: SERIAL/auto-increment constraint on column %q is not supported on ENGINE = vector (use ENGINE = row or template_v1 ENGINE = hybrid)", col.Name)
				}
			}
			isNormalizedCosine := vectorRepresentation == collections.VectorIndexRepresentationCosineNormalizedF32V1
			if isNormalizedCosine {
				if cfg.DocumentFormat != "" && cfg.DocumentFormat != collections.DocumentFormatJSON {
					return fmt.Errorf("treedb/sql: vector_representation %q requires document_format = 'json' (got %q)", vectorRepresentation, cfg.DocumentFormat)
				}
				cfg.DocumentFormat = collections.DocumentFormatJSON
				if cfg.RetainedPayload != "" && cfg.RetainedPayload != collections.ColumnRetainedPayloadNonColumn {
					return fmt.Errorf("treedb/sql: vector_representation %q requires retained_payload = 'non_column' (got %q)", vectorRepresentation, cfg.RetainedPayload)
				}
				cfg.RetainedPayload = collections.ColumnRetainedPayloadNonColumn
			}
			if len(stmt.Columns) > 0 {
				var indices []int
				if hasColumnFilter {
					projected := make(map[string]struct{}, len(columnFilter))
					for _, name := range columnFilter {
						idx, ok := colIdxByName[name]
						if !ok {
							return fmt.Errorf("treedb/sql: WITH columns references undeclared column %q", name)
						}
						if isNormalizedCosine {
							if name == "id" || name == "_id" {
								return fmt.Errorf("treedb/sql: vector_representation %q cannot project %q into typed columns (it stays in retained JSON)", vectorRepresentation, name)
							}
							mc := mappedCols[idx]
							if stmt.Columns[idx].Nullable || (mc.colType != collections.ColumnStoreValueString && mc.colType != collections.ColumnStoreValueFloat32Vector) {
								return fmt.Errorf("treedb/sql: vector_representation %q WITH columns only supports non-null TEXT and VECTOR columns (got %q)", vectorRepresentation, name)
							}
						}
						indices = append(indices, idx)
						projected[name] = struct{}{}
					}
					for i, col := range stmt.Columns {
						if mappedCols[i].isVector && col.VectorDims > 0 {
							if _, ok := projected[col.Name]; !ok {
								return fmt.Errorf("%w: fixed-dimension VECTOR(%d) column %q must be included in WITH (columns = ...) on ENGINE = vector (or use unbounded VECTOR)", ErrUnsupportedSQL, col.VectorDims, col.Name)
							}
						}
					}
				} else {
					for i := range stmt.Columns {
						if mappedCols[i].isJSON {
							continue
						}
						if isNormalizedCosine {
							col := stmt.Columns[i]
							mc := mappedCols[i]
							if col.Name == "id" || col.Name == "_id" {
								continue
							}
							if !col.Nullable && (mc.colType == collections.ColumnStoreValueString || mc.colType == collections.ColumnStoreValueFloat32Vector) {
								indices = append(indices, i)
							}
							continue
						}
						indices = append(indices, i)
					}
				}
				cfg.Columns = make([]collections.ColumnStoreColumn, 0, len(indices))
				for _, idx := range indices {
					c, err := buildTypedColumn(idx)
					if err != nil {
						return err
					}
					if isNormalizedCosine && c.ValueType == collections.ColumnStoreValueString {
						c.Owner = collections.TypedStorageOwnerRowAsset
					}
					cfg.Columns = append(cfg.Columns, c)
				}
			} else if hasColumnFilter {
				return fmt.Errorf("treedb/sql: WITH columns requires table column definitions")
			}
			if hasVectorMetric || hasVectorField || hasVectorQuant || hasVectorM || hasVectorEfConstruction || hasVectorEfSearch || hasVectorRepresentation {
				if hasVectorDim {
					usedVectorDim = true
				}
				fieldName := vectorField
				dim := vectorDim
				if fieldName == "" {
					vecIdx := -1
					for i := range stmt.Columns {
						if mappedCols[i].isVector {
							if vecIdx >= 0 {
								return fmt.Errorf("treedb/sql: ENGINE = vector WITH (metric = ...) is ambiguous with multiple VECTOR columns (specify vector_field)")
							}
							vecIdx = i
						}
					}
					if vecIdx < 0 {
						return fmt.Errorf("treedb/sql: ENGINE = vector WITH (metric = ...) requires a VECTOR column or vector_field option")
					}
					fieldName = stmt.Columns[vecIdx].Name
					if stmt.Columns[vecIdx].VectorDims > 0 {
						if dim > 0 && dim != stmt.Columns[vecIdx].VectorDims {
							return fmt.Errorf("treedb/sql: vector_dim=%d conflicts with column %q dimension %d", dim, fieldName, stmt.Columns[vecIdx].VectorDims)
						}
						dim = stmt.Columns[vecIdx].VectorDims
					}
				} else if idx, ok := colIdxByName[fieldName]; ok {
					if !mappedCols[idx].isVector {
						return fmt.Errorf("treedb/sql: vector_field %q references non-VECTOR column of type %s", fieldName, stmt.Columns[idx].TypeName)
					}
					if stmt.Columns[idx].VectorDims > 0 {
						if dim > 0 && dim != stmt.Columns[idx].VectorDims {
							return fmt.Errorf("treedb/sql: vector_dim=%d conflicts with column %q dimension %d", dim, fieldName, stmt.Columns[idx].VectorDims)
						}
						dim = stmt.Columns[idx].VectorDims
					}
				}
				if dim <= 0 {
					return fmt.Errorf("treedb/sql: ENGINE = vector index on %q requires positive dimension (VECTOR(N) or WITH vector_dim = N)", fieldName)
				}
				metric := collections.VectorMetricCosine
				if hasVectorMetric {
					metric = vectorMetric
				}
				if isNormalizedCosine {
					if metric != collections.VectorMetricCosine {
						return fmt.Errorf("treedb/sql: vector_representation %q requires metric = 'cosine'", vectorRepresentation)
					}
					if idx, ok := colIdxByName[fieldName]; ok && stmt.Columns[idx].Nullable {
						return fmt.Errorf("treedb/sql: vector_representation %q requires vector column %q to be NOT NULL", vectorRepresentation, fieldName)
					}
				}
				vecDef := collections.VectorIndexDefinition{
					Name:             "vec_" + fieldName,
					Field:            fieldName,
					Dimensions:       dim,
					Metric:           metric,
					M:                vectorM,
					EfConstruction:   vectorEfConstruction,
					EfSearch:         vectorEfSearch,
					Representation:   vectorRepresentation,
					QuantizedIndexes: vectorQuantized,
				}
				if len(vecDef.QuantizedIndexes) > 0 || isNormalizedCosine || cfg.RetainedPayload == collections.ColumnRetainedPayloadNonColumn {
					vecDef.Strategy = collections.VectorIndexStrategyColumnGraph
				}
				initialVectorIndexes = []collections.VectorIndexDefinition{vecDef}
			}
			if hasVectorDim && !usedVectorDim {
				return fmt.Errorf("treedb/sql: CREATE TABLE option \"vector_dim\" on ENGINE = vector requires a VECTOR column or WITH (vector_field = ...)")
			}
		}

		if (stmt.PartitionBy != nil || stmt.PartitionOf != nil) && cfg.RowSchema == nil {
			return fmt.Errorf("%w: partitioned table DDL requires a strict row schema (ENGINE = row or hybrid)", ErrUnsupportedSQL)
		}
		for _, col := range stmt.Columns {
			if col.GeneratedExpr != "" && cfg.RowSchema == nil {
				return fmt.Errorf("treedb/sql: GENERATED ALWAYS AS (...) STORED column %q is only supported on tables with a strict row schema (ENGINE = row or template_v1 ENGINE = hybrid)", col.Name)
			}
		}
		if err := validateGeneratedColumnDefs(stmt.Name, stmt.Columns); err != nil {
			return err
		}
		if err := resolveCreateTableConstraints(mgr, tx, stmt, cfg.RowSchema); err != nil {
			return err
		}

		if _, hasDeclaredID := colIdxByName["_id"]; hasDeclaredID && cfg.RowSchema == nil && !allowDocDeclaredID {
			return fmt.Errorf("treedb/sql: declared column \"_id\" is only supported on tables with a strict row schema (ENGINE = row or template_v1 ENGINE = hybrid)")
		}
		if cfg.RowSchema == nil && engine != collections.EngineDocument && len(stmt.Columns) > 0 && vectorRepresentation != collections.VectorIndexRepresentationCosineNormalizedF32V1 {
			projected := make(map[string]struct{}, len(cfg.Columns))
			for _, c := range cfg.Columns {
				projected[c.Name] = struct{}{}
				if c.Path != "" {
					projected[c.Path] = struct{}{}
				}
			}
			for _, col := range stmt.Columns {
				if _, ok := projected[col.Name]; !ok {
					return fmt.Errorf("treedb/sql: declared column %q on ENGINE = %s without a strict row schema must be projected into typed storage (include it in WITH columns or use ENGINE = row / template-v1 ENGINE = hybrid)", col.Name, engine)
				}
			}
		}

		if err := applyCreateTableOrderBySortKey(stmt.OrderBy, &cfg); err != nil {
			return err
		}
		opts, err := collections.CollectionOptionsForEngine(engine, cfg)
		if err != nil {
			return err
		}
		applyCreateTableOrderByOptions(&opts, stmt.OrderBy)
		if (vectorRepresentation == collections.VectorIndexRepresentationCosineNormalizedF32V1 ||
			(engine == collections.EngineVector && cfg.RetainedPayload == collections.ColumnRetainedPayloadNonColumn)) && opts.ColumnStore != nil {
			opts.ColumnStore.RetainedPayload = collections.ColumnRetainedPayloadNonColumn
			opts.ColumnStore.RetainedPayloadEncoding = collections.ColumnRetainedPayloadEncodingJSON
		}
		if len(stmt.Columns) > 0 {
			declared := make([]string, len(stmt.Columns))
			for i, col := range stmt.Columns {
				declared[i] = col.Name
			}
			opts.DeclaredColumns = &declared
		} else if stmt.HasColumnList {
			declared := make([]string, 0)
			opts.DeclaredColumns = &declared
		}

		outMeta = collections.CollectionMeta{
			Name:          stmt.Name,
			Options:       opts,
			Indexes:       copiedIndexes,
			TextIndexes:   copiedTextIndexes,
			VectorIndexes: append(initialVectorIndexes, copiedVectorIndexes...),
		}
		outEng = engine
		return nil
	}()
	return outMeta, outEng, err
}

func expandCreateTableLikes(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stmt *CreateTableStmt,
	listCatalogMetas func() ([]collections.CollectionMeta, error),
) (*CreateTableStmt, []collections.IndexDefinition, []collections.TextIndexDefinition, []collections.VectorIndexDefinition, error) {
	if len(stmt.Likes) == 0 {
		return stmt, nil, nil, nil, nil
	}

	var takenNames map[string]struct{}
	ensureTakenNames := func() error {
		if takenNames != nil {
			return nil
		}
		takenNames = make(map[string]struct{}, 16)
		takenNames[bareTableQualifier(stmt.Name)] = struct{}{}
		var (
			metas []collections.CollectionMeta
			err   error
		)
		if listCatalogMetas != nil {
			metas, err = listCatalogMetas()
		} else {
			metas, err = mgr.ListCollections()
		}
		if err != nil {
			return err
		}
		for _, m := range metas {
			if isReservedInternalCollection(m.Name) {
				continue
			}
			addMetaRelationNames(takenNames, m)
		}
		return nil
	}

	expanded := *stmt
	expanded.Columns = make([]ColumnDef, 0, len(stmt.Columns))
	expanded.Checks = append([]CheckConstraintDef(nil), stmt.Checks...)
	expanded.Likes = nil

	var (
		copiedIndexes       []collections.IndexDefinition
		copiedTextIndexes   []collections.TextIndexDefinition
		copiedVectorIndexes []collections.VectorIndexDefinition
	)

	likeIdx := 0
	emitLikesAt := func(pos int) error {
		for likeIdx < len(stmt.Likes) && stmt.Likes[likeIdx].InsertAt == pos {
			lc := stmt.Likes[likeIdx]
			likeIdx++

			srcMeta, err := lookupLikeSourceMeta(ctx, mgr, tx, lc.SourceTable)
			if err != nil {
				return err
			}

			srcCols, err := likeColumnsFromMeta(srcMeta, lc)
			if err != nil {
				return err
			}
			expanded.Columns = append(expanded.Columns, srcCols...)

			if lc.IncludeConstraints && srcMeta.Options.RowSchema != nil {
				for _, cc := range srcMeta.Options.RowSchema.CheckConstraints {
					expanded.Checks = append(expanded.Checks, CheckConstraintDef{
						Name:    cc.Name,
						ExprSQL: rebindCheckExprSQL(cc.Expr, lc.SourceTable),
					})
				}
			}

			if lc.IncludeIndexes && (len(srcMeta.Indexes) > 0 || len(srcMeta.TextIndexes) > 0 || len(srcMeta.VectorIndexes) > 0) {
				if err := ensureTakenNames(); err != nil {
					return err
				}
				addMetaRelationNames(takenNames, srcMeta)
				for _, idx := range srcMeta.Indexes {
					cp := idx
					newName := pgDefaultIndexName(stmt.Name, indexColumnSpecsFromDef(idx), func(n string) bool {
						_, ok := takenNames[n]
						return ok
					})
					takenNames[newName] = struct{}{}
					cp.Name = newName
					copiedIndexes = append(copiedIndexes, cp)
				}
				for _, tidx := range srcMeta.TextIndexes {
					cp := tidx
					cols := make([]IndexColumnSpec, 0, len(tidx.Fields))
					for _, f := range tidx.Fields {
						cols = append(cols, IndexColumnSpec{Column: f.Field})
					}
					newName := pgDefaultIndexName(stmt.Name, cols, func(n string) bool {
						_, ok := takenNames[n]
						return ok
					})
					takenNames[newName] = struct{}{}
					cp.Name = newName
					copiedTextIndexes = append(copiedTextIndexes, cp)
				}
				for _, vidx := range srcMeta.VectorIndexes {
					cp := vidx
					newName := pgDefaultIndexName(stmt.Name, []IndexColumnSpec{{Column: vidx.Field}}, func(n string) bool {
						_, ok := takenNames[n]
						return ok
					})
					takenNames[newName] = struct{}{}
					cp.Name = newName
					copiedVectorIndexes = append(copiedVectorIndexes, cp)
				}
			}
		}
		return nil
	}

	for i, col := range stmt.Columns {
		if err := emitLikesAt(i); err != nil {
			return nil, nil, nil, nil, err
		}
		expanded.Columns = append(expanded.Columns, col)
	}
	if err := emitLikesAt(len(stmt.Columns)); err != nil {
		return nil, nil, nil, nil, err
	}

	if expanded.TablePrimaryKey != "" {
		found := false
		for i := range expanded.Columns {
			if expanded.Columns[i].Name == expanded.TablePrimaryKey {
				if expanded.Columns[i].PrimaryKey {
					return nil, nil, nil, nil, fmt.Errorf("treedb/sql: multiple PRIMARY KEY columns (%q and %q) are not supported", expanded.TablePrimaryKey, expanded.TablePrimaryKey)
				}
				expanded.Columns[i].PrimaryKey = true
				expanded.Columns[i].Nullable = false
				found = true
				break
			}
		}
		if !found {
			return nil, nil, nil, nil, fmt.Errorf("%w: PRIMARY KEY column %q does not exist in table %q", ErrSyntax, expanded.TablePrimaryKey, expanded.Name)
		}
		expanded.TablePrimaryKey = ""
	}

	return &expanded, copiedIndexes, copiedTextIndexes, copiedVectorIndexes, nil
}

func lookupLikeSourceMeta(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	srcName string,
) (collections.CollectionMeta, error) {
	if isReservedInternalCollection(srcName) {
		return collections.CollectionMeta{}, fmt.Errorf("%w: relation %q does not exist", collections.ErrCollectionNotFound, srcName)
	}
	var (
		meta collections.CollectionMeta
		err  error
	)
	if tx != nil {
		meta, err = tx.Meta(srcName)
	} else {
		var col *collections.Collection
		col, err = mgr.OpenCollection(srcName)
		if err == nil {
			meta = col.Meta()
		}
	}
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if _, isView, viewErr := lookupView(ctx, mgr, srcName); viewErr == nil && isView {
				return collections.CollectionMeta{}, fmt.Errorf("%w: CREATE TABLE ... LIKE view %q is not supported", ErrUnsupportedSQL, srcName)
			}
			return collections.CollectionMeta{}, fmt.Errorf("%w: relation %q does not exist", collections.ErrCollectionNotFound, srcName)
		}
		return collections.CollectionMeta{}, err
	}
	return meta, nil
}

func likeColumnsFromMeta(meta collections.CollectionMeta, lc CreateTableLikeClause) ([]ColumnDef, error) {
	layout, layoutErr := collections.ResolveTypedStorageLayout(meta)
	if meta.Options.RowSchema != nil {
		vecDims := make(map[string]int)
		if meta.Options.ColumnSidecars != nil {
			for _, c := range meta.Options.ColumnSidecars.Columns {
				if c.VectorDims > 0 {
					vecDims[c.Name] = c.VectorDims
				}
			}
		}
		if layoutErr == nil && layout.Enabled {
			for _, f := range layout.Fields {
				if f.VectorDims > 0 && f.Name != "" {
					vecDims[f.Name] = f.VectorDims
				}
			}
		}
		cols := make([]ColumnDef, 0, len(meta.Options.RowSchema.Columns))
		for _, rc := range meta.Options.RowSchema.Columns {
			typeName, err := rowColumnTypeToSQLType(rc.Type)
			if err != nil {
				return nil, err
			}
			if rc.ArrayElementType != "" {
				typeName = rc.ArrayElementType + "[]"
			}
			var genExpr string
			if lc.IncludeGenerated && rc.GeneratedExpr != "" {
				genExpr = rebindCheckExprSQL(rc.GeneratedExpr, lc.SourceTable)
			}
			cols = append(cols, ColumnDef{
				Name:          rc.Name,
				TypeName:      typeName,
				VectorDims:    vecDims[rc.Name],
				Nullable:      rc.Nullable,
				PrimaryKey:    lc.IncludeIndexes && rc.PrimaryKey,
				AutoIncrement: lc.IncludeDefaults && rc.AutoIncrement,
				GeneratedExpr: genExpr,
			})
		}
		return cols, nil
	}
	if layoutErr == nil && layout.Enabled && len(layout.Fields) > 0 {
		byName := make(map[string]ColumnDef, len(layout.Fields))
		order := make([]string, 0, len(layout.Fields))
		for _, f := range layout.Fields {
			name := f.Name
			if name == "" {
				name = f.Path
			}
			typeName, err := typedFieldValueTypeToSQLType(string(f.ValueType))
			if err != nil {
				return nil, err
			}
			if _, exists := byName[name]; !exists {
				order = append(order, name)
			}
			byName[name] = ColumnDef{
				Name:       name,
				TypeName:   typeName,
				VectorDims: f.VectorDims,
				Nullable:   f.Nullable,
			}
		}
		return orderLikeTypedColumns(meta, byName, order)
	}
	if meta.Options.ColumnSidecars != nil && len(meta.Options.ColumnSidecars.Columns) > 0 {
		byName := make(map[string]ColumnDef, len(meta.Options.ColumnSidecars.Columns))
		order := make([]string, 0, len(meta.Options.ColumnSidecars.Columns))
		for _, c := range meta.Options.ColumnSidecars.Columns {
			typeName, err := typedFieldValueTypeToSQLType(string(c.ValueType))
			if err != nil {
				return nil, err
			}
			if _, exists := byName[c.Name]; !exists {
				order = append(order, c.Name)
			}
			byName[c.Name] = ColumnDef{
				Name:       c.Name,
				TypeName:   typeName,
				VectorDims: c.VectorDims,
				Nullable:   c.Nullable,
			}
		}
		return orderLikeTypedColumns(meta, byName, order)
	}
	if meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0 {
		return nil, fmt.Errorf("%w: CREATE TABLE ... LIKE document table %q with declared columns is not supported (column types are not persisted on ENGINE = document)", ErrUnsupportedSQL, meta.Name)
	}
	return nil, nil
}

func orderLikeTypedColumns(meta collections.CollectionMeta, byName map[string]ColumnDef, fallbackOrder []string) ([]ColumnDef, error) {
	if meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0 {
		declared := *meta.Options.DeclaredColumns
		cols := make([]ColumnDef, 0, len(declared))
		seen := make(map[string]struct{}, len(declared))
		for _, name := range declared {
			col, ok := byName[name]
			if !ok {
				return nil, fmt.Errorf("%w: CREATE TABLE ... LIKE table %q cannot recover column type for unprojected column %q", ErrUnsupportedSQL, meta.Name, name)
			}
			cols = append(cols, col)
			seen[name] = struct{}{}
		}
		for _, name := range fallbackOrder {
			if _, ok := seen[name]; !ok {
				cols = append(cols, byName[name])
			}
		}
		return cols, nil
	}
	cols := make([]ColumnDef, 0, len(fallbackOrder))
	for _, name := range fallbackOrder {
		cols = append(cols, byName[name])
	}
	return cols, nil
}

// rebindCheckExprSQL rewrites source-table-qualified column references
// (e.g. src.v or "src".v) in a copied CHECK expression to unqualified
// column references (v), leaving string literals and unrelated tokens intact.
func rebindCheckExprSQL(exprSQL, srcTable string) string {
	bareSrc := bareTableQualifier(srcTable)
	lex := NewLexer(exprSQL)
	var toks []Token
	for {
		t := lex.Next()
		if t.Kind == TokEOF {
			break
		}
		if t.Kind == TokError {
			return exprSQL
		}
		toks = append(toks, t)
	}
	if len(toks) < 3 {
		return exprSQL
	}
	matchesSrc := func(tok Token) bool {
		if tok.Kind == TokIdent {
			return strings.EqualFold(tok.Raw, srcTable) || strings.EqualFold(tok.Raw, bareSrc)
		}
		if tok.Kind == TokQuotedIdent {
			unq := unescapeSQLQuote(tok.Raw, '"')
			return unq == srcTable || unq == bareSrc
		}
		return false
	}
	var sb strings.Builder
	last := 0
	for i := 0; i < len(toks); i++ {
		if i+2 < len(toks) && toks[i+1].Kind == TokDot &&
			(toks[i+2].Kind == TokIdent || toks[i+2].Kind == TokQuotedIdent || isSoftIdentKeyword(toks[i+2].Kind)) &&
			matchesSrc(toks[i]) {
			if i > 0 && toks[i-1].Kind == TokDot {
				continue
			}
			sb.WriteString(exprSQL[last:toks[i].Pos])
			last = toks[i+2].Pos
			i++
		}
	}
	if last == 0 {
		return exprSQL
	}
	sb.WriteString(exprSQL[last:])
	return sb.String()
}

func rowColumnTypeToSQLType(t collections.RowColumnType) (string, error) {
	switch t {
	case collections.RowColInt64:
		return "BIGINT", nil
	case collections.RowColUint64:
		return "UBIGINT", nil
	case collections.RowColFloat64:
		return "DOUBLE PRECISION", nil
	case collections.RowColBool:
		return "BOOLEAN", nil
	case collections.RowColString:
		return "TEXT", nil
	case collections.RowColBytes:
		return "BYTEA", nil
	case collections.RowColJSON:
		return "JSONB", nil
	case collections.RowColFloat32Vector:
		return "VECTOR", nil
	default:
		return "", fmt.Errorf("%w: CREATE TABLE ... LIKE unsupported source column type %q", ErrUnsupportedSQL, t)
	}
}

func typedFieldValueTypeToSQLType(t string) (string, error) {
	switch t {
	case "bool":
		return "BOOLEAN", nil
	case "int8", "int16", "int32", "int64":
		return "BIGINT", nil
	case "uint8", "uint16", "uint32", "uint64":
		return "UBIGINT", nil
	case "float16", "bfloat16", "float32", "double":
		return "DOUBLE PRECISION", nil
	case "string":
		return "TEXT", nil
	case "bytes":
		return "BYTEA", nil
	case "float32_vector":
		return "VECTOR", nil
	default:
		return "", fmt.Errorf("%w: CREATE TABLE ... LIKE unsupported source typed-storage column type %q", ErrUnsupportedSQL, t)
	}
}

func indexColumnSpecsFromDef(idx collections.IndexDefinition) []IndexColumnSpec {
	if len(idx.Components) > 0 {
		cols := make([]IndexColumnSpec, 0, len(idx.Components))
		for _, c := range idx.Components {
			cols = append(cols, IndexColumnSpec{Column: c.Field})
		}
		return cols
	}
	if idx.Field != "" {
		return []IndexColumnSpec{{Column: idx.Field}}
	}
	return nil
}

func execCreateTableAsSelect(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *CreateTableStmt,
	params []ParamValue,
	defaultFormat collections.DocumentFormat,
	qOpts query.QueryOptions,
	tempOwnerOut *uint64,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if mgr == nil {
		return 0, errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil || stmt.AsSelect == nil {
		return 0, fmt.Errorf("%w: nil CREATE TABLE AS SELECT statement", ErrSyntax)
	}
	if err := collections.ValidateCollectionName(stmt.Name); err != nil {
		return 0, err
	}
	if isReservedInternalCollection(stmt.Name) {
		return 0, fmt.Errorf("treedb/sql: table name %q is reserved", stmt.Name)
	}
	if stmt.AsSelect.Explain {
		return 0, fmt.Errorf("%w: EXPLAIN is not allowed in CREATE TABLE ... AS SELECT", ErrUnsupportedSQL)
	}
	if _, isView, err := lookupView(ctx, mgr, stmt.Name); err != nil {
		return 0, err
	} else if isView {
		return 0, fmt.Errorf("treedb/sql: cannot create table %q: a view with the same name already exists", stmt.Name)
	}
	if stmt.IfNotExists {
		unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
		if err != nil {
			return 0, err
		}
		exists, err := tableExists(mgr, stmt.Name)
		unlock()
		if err != nil {
			return 0, err
		}
		if exists {
			return 0, nil
		}
	}

	var (
		cols      []string
		projTypes []string
		rows      [][]query.Value
	)
	if stmt.WithNoData {
		var err error
		cols, projTypes, err = inferCTASProjectionSchema(ctx, mgr, stmt.AsSelect, params, nil, nil)
		if err != nil {
			return 0, err
		}
		if err := validateSelectForWithNoData(ctx, mgr, stmt.AsSelect, params, qOpts); err != nil {
			return 0, err
		}
	} else {
		projCols, pTypes, projErr := inferCTASProjectionSchema(ctx, mgr, stmt.AsSelect, params, nil, nil)
		var err error
		cols, rows, err = materializeSelectWithCols(ctx, mgr, stmt.AsSelect, params, qOpts)
		if err != nil {
			return 0, err
		}
		if projErr == nil && len(projCols) == len(cols) {
			projTypes = pTypes
		}
	}
	colDefs, colNames, mixedTypes, err := inferCTASColumns(cols, projTypes, rows, stmt.Name)
	if err != nil {
		return 0, err
	}

	createStmt := *stmt
	createStmt.AsSelect = nil
	createStmt.WithNoData = false
	createStmt.Columns = colDefs
	hasBytes, needsBSON, hasLargeUint64 := ctasInspectBSONRequirements(colDefs, projTypes, rows, stmt.AsSelect)
	explicitDocFmt := ""
	for _, opt := range createStmt.Options {
		if opt.Key == "document_format" && !opt.IsList {
			explicitDocFmt = strings.ToLower(strings.TrimSpace(opt.Value))
		}
	}
	if !createStmt.HasEngine && (mixedTypes || needsBSON) {
		if hasBytes || needsBSON {
			if hasLargeUint64 || (explicitDocFmt != "" && explicitDocFmt != "bson") {
				return 0, fmt.Errorf("%w: CREATE TABLE %q AS SELECT cannot preserve native BSON/BYTEA values without BSON document storage", ErrUnsupportedSQL, stmt.Name)
			}
			if explicitDocFmt == "" {
				optsCopy := make([]DDLOption, len(createStmt.Options), len(createStmt.Options)+1)
				copy(optsCopy, createStmt.Options)
				optsCopy = append(optsCopy, DDLOption{Key: "document_format", Value: "bson"})
				createStmt.Options = optsCopy
			}
		}
		createStmt.Engine = "document"
		createStmt.HasEngine = true
	} else if createStmt.HasEngine && strings.EqualFold(strings.TrimSpace(createStmt.Engine), "document") {
		if hasBytes || needsBSON {
			if hasLargeUint64 || (explicitDocFmt != "" && explicitDocFmt != "bson") {
				return 0, fmt.Errorf("%w: CREATE TABLE %q AS SELECT with ENGINE = document cannot preserve BYTEA or native BSON values without document_format = 'bson'", ErrUnsupportedSQL, stmt.Name)
			}
			if explicitDocFmt == "" {
				optsCopy := make([]DDLOption, len(createStmt.Options), len(createStmt.Options)+1)
				copy(optsCopy, createStmt.Options)
				optsCopy = append(optsCopy, DDLOption{Key: "document_format", Value: "bson"})
				createStmt.Options = optsCopy
			}
		}
	} else if needsBSON {
		return 0, fmt.Errorf("%w: CREATE TABLE %q AS SELECT cannot preserve nested BYTEA or native BSON ObjectID/DateTime values without ENGINE = document WITH (document_format = 'bson')", ErrUnsupportedSQL, stmt.Name)
	}
	// Serialize destination creation, population, and failure rollback under a
	// single exclusive table lock so concurrent DDL cannot drop/replace the
	// table between creation and rollback.
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
	if err != nil {
		return 0, err
	}
	defer unlock()

	var created bool
	if err := execCreateTableWithCreatedLocked(ctx, mgr, &createStmt, tempOwnerOut, &created, true); err != nil {
		return 0, err
	}
	if !created {
		return 0, nil
	}
	if stmt.WithNoData || len(rows) == 0 {
		return 0, nil
	}

	insStmt := &InsertStmt{
		Table:   stmt.Name,
		Columns: colNames,
		Rows:    valuesToLiteralExprRows(rows),
	}
	n, err := execInsertLocked(ctx, mgr, insStmt, -1, nil, defaultFormat, qOpts)
	if err != nil {
		if _, dropErr := mgr.DropCollection(stmt.Name); dropErr == nil {
			if tempOwnerOut != nil && *tempOwnerOut != 0 {
				key := makeTableLockKey(mgr, stmt.Name)
				tempTableOwnerMu.Lock()
				if tempTableOwners[key] == *tempOwnerOut {
					delete(tempTableOwners, key)
				}
				tempTableOwnerMu.Unlock()
				*tempOwnerOut = 0
			}
		}
		return 0, err
	}
	return n, nil
}

func ctasInspectBSONRequirements(colDefs []ColumnDef, projTypes []string, rows [][]query.Value, sel *SelectStmt) (hasBytes bool, needsBSON bool, hasLargeUint64 bool) {
	for _, c := range colDefs {
		if strings.EqualFold(c.TypeName, "BYTEA") {
			hasBytes = true
		}
	}
	for _, pt := range projTypes {
		if pt == ctasTypeByteaArray {
			hasBytes = true
			needsBSON = true
		}
	}
	if sel != nil {
		for _, item := range sel.Select {
			if !item.Star && exprHasNestedByteaProjection(item.Expr, false) {
				hasBytes = true
				needsBSON = true
			}
		}
	}
	var walk func(v query.Value, nested bool)
	walk = func(v query.Value, nested bool) {
		switch v.Kind {
		case query.KindBytes:
			hasBytes = true
			if nested || v.I64 != 0 {
				needsBSON = true
			}
		case query.KindObjectID, query.KindDateTime:
			needsBSON = true
		case query.KindUint64:
			if v.U64 > math.MaxInt64 {
				hasLargeUint64 = true
			}
		case query.KindArray:
			for _, e := range v.Elems {
				walk(e, true)
			}
		case query.KindObject:
			for i := 1; i < len(v.Elems); i += 2 {
				walk(v.Elems[i], true)
			}
		}
	}
	for _, row := range rows {
		for _, v := range row {
			walk(v, false)
		}
	}
	return hasBytes, needsBSON, hasLargeUint64
}

func exprHasNestedByteaProjection(e Expr, insideArray bool) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprHasNestedByteaProjection(elem, true) {
				return true
			}
		}
	case *CastExpr:
		norm, err := normalizeCastTargetType(n.TargetType)
		if err == nil {
			if strings.HasSuffix(norm, "[]") {
				base := norm
				for strings.HasSuffix(base, "[]") {
					base = strings.TrimSuffix(base, "[]")
				}
				return base == "BYTEA"
			}
			if norm == "BYTEA" {
				return insideArray
			}
			// Non-BYTEA casts (e.g. ::text, ::json, ::int) cannot produce native binary values.
			return false
		}
		return exprHasNestedByteaProjection(n.Expr, insideArray)
	case *LiteralExpr:
		if insideArray && n.Val.Kind == query.KindBytes {
			return true
		}
	}
	return false
}

func inferCTASColumns(cols []string, projTypes []string, rows [][]query.Value, tableName string) ([]ColumnDef, []string, bool, error) {
	if len(cols) == 0 {
		return nil, nil, false, fmt.Errorf("treedb/sql: CREATE TABLE %q AS SELECT produced zero columns", tableName)
	}
	defs := make([]ColumnDef, len(cols))
	names := make([]string, len(cols))
	seen := make(map[string]struct{}, len(cols))
	mixedTypes := false

	resolved := make([]string, len(cols))
	for i, raw := range cols {
		name := strings.TrimSpace(raw)
		if dot := strings.LastIndexByte(name, '.'); dot >= 0 && dot+1 < len(name) {
			name = strings.TrimSpace(name[dot+1:])
		}
		if name == "" || name == "_doc" || name == "_score" || strings.ContainsAny(name, ".\\\x00") {
			continue
		}
		if _, dup := seen[name]; dup {
			return nil, nil, false, fmt.Errorf("treedb/sql: duplicate column %q in CREATE TABLE %q", name, tableName)
		}
		seen[name] = struct{}{}
		resolved[i] = name
	}

	for i := range cols {
		name := resolved[i]
		if name == "" {
			for k := i + 1; ; k++ {
				cand := fmt.Sprintf("col%d", k)
				if _, dup := seen[cand]; !dup {
					name = cand
					seen[cand] = struct{}{}
					break
				}
			}
		}
		names[i] = name

		fallbackType := ""
		if i < len(projTypes) {
			fallbackType = projTypes[i]
		}
		typeName, colMixed := inferCTASColumnType(rows, i, name, fallbackType)
		if colMixed {
			mixedTypes = true
		}
		defs[i] = ColumnDef{
			Name:     name,
			TypeName: typeName,
			Nullable: true,
		}
	}
	return defs, names, mixedTypes, nil
}

const maxExactFloat64Int64 int64 = 1 << 53
const maxExactFloat64Uint64 uint64 = 1 << 53
const ctasTypeMixed = "__MIXED__"
const ctasTypeByteaArray = "__BYTEA_ARRAY__"
const ctasBSONSourceKey = "\x00bson_source"

func inferCTASColumnType(rows [][]query.Value, colIdx int, colName string, fallbackType string) (string, bool) {
	if colName == "_id" {
		return "TEXT", false
	}
	var (
		hasInt64        bool
		hasNegInt64     bool
		hasUint64       bool
		hasLargeUint64  bool
		hasFloat64      bool
		hasImpreciseInt bool
		otherType       string
		hasNonNull      bool
	)
	for _, row := range rows {
		if colIdx >= len(row) {
			continue
		}
		v := row[colIdx]
		if v.IsNullOrMissing() {
			continue
		}
		hasNonNull = true
		switch v.Kind {
		case query.KindInt64:
			hasInt64 = true
			if v.I64 < 0 {
				hasNegInt64 = true
			}
			if v.I64 > maxExactFloat64Int64 || v.I64 < -maxExactFloat64Int64 {
				hasImpreciseInt = true
			}
		case query.KindUint64:
			hasUint64 = true
			if v.U64 > math.MaxInt64 {
				hasLargeUint64 = true
			}
			if v.U64 > maxExactFloat64Uint64 {
				hasImpreciseInt = true
			}
		case query.KindFloat64:
			hasFloat64 = true
		case query.KindBool:
			if otherType != "" && otherType != "BOOL" {
				return "TEXT", true
			}
			otherType = "BOOL"
		case query.KindString, query.KindDateTime, query.KindObjectID:
			if otherType != "" && otherType != "TEXT" {
				return "TEXT", true
			}
			otherType = "TEXT"
		case query.KindBytes:
			if otherType != "" && otherType != "BYTEA" {
				return "TEXT", true
			}
			otherType = "BYTEA"
		case query.KindArray, query.KindObject:
			if otherType != "" && otherType != "JSON" {
				return "TEXT", true
			}
			otherType = "JSON"
		default:
			if otherType != "" && otherType != "TEXT" {
				return "TEXT", true
			}
			otherType = "TEXT"
		}
	}
	if !hasNonNull {
		if fallbackType == ctasTypeMixed {
			return "TEXT", true
		}
		if fallbackType == ctasTypeByteaArray {
			return "JSON", true
		}
		if fallbackType != "" {
			return fallbackType, false
		}
		return "TEXT", false
	}
	hasNumeric := hasInt64 || hasUint64 || hasFloat64
	if hasNumeric && otherType != "" {
		return "TEXT", true
	}
	if otherType != "" {
		if otherType == "JSON" {
			if _, isArr := parseArrayColumnTypeName(fallbackType); isArr {
				return fallbackType, false
			}
		}
		return otherType, false
	}
	if hasFloat64 {
		if (hasInt64 || hasUint64) && hasImpreciseInt {
			return "TEXT", true
		}
		return "DOUBLE", false
	}
	if hasInt64 && hasUint64 {
		if !hasLargeUint64 {
			return "BIGINT", false
		}
		if !hasNegInt64 {
			return "UBIGINT", false
		}
		return "TEXT", true
	}
	if hasUint64 {
		return "UBIGINT", false
	}
	return "BIGINT", false
}

type ctasSourceSchema struct {
	cols  []string
	types []string
}

func discoverSchemalessCollectionFields(ctx context.Context, col *collections.Collection) ([]string, error) {
	docFmt := col.StorageLayoutSummary().DocumentFormat
	var mat *collections.StoredDocumentJSONMaterializer
	if docFmt == collections.DocumentFormatTemplateV1 {
		var err error
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() { _ = mat.Close() }()
	}
	var matBuf []byte
	colSet := map[string]struct{}{"_id": {}}
	cols := []string{"_id"}
	_, err := col.ScanBorrowedDocumentsRangeFuncContext(ctx, collections.PrimaryKeyRangeScanOptions{}, math.MaxInt, func(rec collections.BorrowedDocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		raw := rec.Document
		if len(raw) == 0 {
			return true, nil
		}
		switch docFmt {
		case collections.DocumentFormatTemplateV1:
			if raw[0] != '{' && mat != nil {
				var mErr error
				matBuf, mErr = mat.MaterializeJSONInto(matBuf[:0], raw)
				if mErr != nil {
					return false, mErr
				}
				raw = matBuf
			}
			var obj map[string]json.RawMessage
			if json.Unmarshal(raw, &obj) == nil {
				for k := range obj {
					if _, exists := colSet[k]; !exists {
						colSet[k] = struct{}{}
						cols = append(cols, k)
					}
				}
			}
		case collections.DocumentFormatBSON:
			var doc bson.D
			if bson.Unmarshal(raw, &doc) == nil {
				for _, elem := range doc {
					if _, exists := colSet[elem.Key]; !exists {
						colSet[elem.Key] = struct{}{}
						cols = append(cols, elem.Key)
					}
				}
			}
		default:
			var obj map[string]json.RawMessage
			if json.Unmarshal(raw, &obj) == nil {
				for k := range obj {
					if _, exists := colSet[k]; !exists {
						colSet[k] = struct{}{}
						cols = append(cols, k)
					}
				}
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if len(cols) > 1 {
		slices.Sort(cols[1:])
	}
	return cols, nil
}

func pgOIDToCTASName(oid uint32) string {
	switch oid {
	case 16: // bool
		return "BOOL"
	case 17: // bytea
		return "BYTEA"
	case 20, 21, 23, 26: // int8, int2, int4, oid
		return "BIGINT"
	case 700, 701, 1700: // float4, float8, numeric
		return "DOUBLE"
	case 114, 3802, 1000, 1005, 1007, 1009, 1015, 1016, 1021, 1022, 1028: // json, jsonb, array OIDs
		return "JSON"
	default:
		return "TEXT"
	}
}

func rowColTypeToCTASName(t collections.RowColumnType) string {
	switch t {
	case collections.RowColInt64:
		return "BIGINT"
	case collections.RowColUint64:
		return "UBIGINT"
	case collections.RowColFloat64:
		return "DOUBLE"
	case collections.RowColBool:
		return "BOOL"
	case collections.RowColString:
		return "TEXT"
	case collections.RowColBytes:
		return "BYTEA"
	case collections.RowColJSON:
		return ctasTypeMixed
	case collections.RowColFloat32Vector:
		return "JSON"
	default:
		return ""
	}
}

func typedFieldTypeToCTASName(valType string) string {
	switch strings.ToLower(strings.TrimSpace(valType)) {
	case "int64":
		return "BIGINT"
	case "uint64":
		return "UBIGINT"
	case "double", "float64":
		return "DOUBLE"
	case "bool":
		return "BOOL"
	case "string":
		return "TEXT"
	case "bytes":
		return "BYTEA"
	case "float32_vector":
		return "JSON"
	default:
		return ""
	}
}

func validateSelectForWithNoData(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sel *SelectStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) error {
	if sel == nil {
		return nil
	}
	if !sel.HasExtended && sel.From.Name != "" && sel.From.Subquery == nil {
		if col, err := mgr.OpenCollection(sel.From.Name); err == nil {
			useExtended := false
			if sel.Join != nil {
				if _, jErr := mgr.OpenCollection(sel.Join.Table); errors.Is(jErr, collections.ErrCollectionNotFound) {
					if _, isView, vErr := lookupView(ctx, mgr, sel.Join.Table); (vErr == nil && isView) || isVirtualCatalogTable(sel.Join.Table) {
						useExtended = true
					}
				}
				if !useExtended && postJoinUnnestResolvesToJoin(mgr, sel, nil) {
					useExtended = true
				}
			}
			if !useExtended {
				_, cErr := compileSelectWithContext(ctx, col, mgr, sel, params, qOpts, DatabaseNameFromContext(ctx))
				return cErr
			}
		}
	}
	return validateSelectExprsStatic(ctx, mgr, sel, nil, nil)
}

func validateSelectExprsStatic(ctx context.Context, mgr *collections.CollectionManager, sel *SelectStmt, outerCTEs map[string]bool, seenViews map[string]bool) error {
	if sel == nil {
		return nil
	}
	localCTEs := make(map[string]bool, len(outerCTEs)+len(sel.With))
	for k, v := range outerCTEs {
		localCTEs[k] = v
	}
	for _, cte := range sel.With {
		if cte != nil {
			if err := validateSelectExprsStatic(ctx, mgr, cte.Query, localCTEs, seenViews); err != nil {
				return err
			}
			if cte.Name != "" {
				localCTEs[cte.Name] = true
			}
		}
	}
	checkRel := func(name string, sub *SelectStmt) error {
		if sub != nil {
			return validateSelectExprsStatic(ctx, mgr, sub, localCTEs, seenViews)
		}
		if name == "" || localCTEs[name] || isVirtualCatalogTable(name) {
			return nil
		}
		if _, err := mgr.OpenCollection(name); err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				if viewSQL, isView, vErr := lookupView(ctx, mgr, name); vErr == nil && isView {
					if seenViews[name] {
						return fmt.Errorf("%w: cyclic view reference %q", ErrUnsupportedSQL, name)
					}
					nextSeen := make(map[string]bool, len(seenViews)+1)
					for k, v := range seenViews {
						nextSeen[k] = v
					}
					nextSeen[name] = true
					vStmt, pErr := Parse(viewSQL)
					if pErr != nil {
						return pErr
					}
					if vSel, ok := vStmt.(*SelectStmt); ok {
						return validateSelectExprsStatic(ctx, mgr, vSel, nil, nextSeen)
					}
					return nil
				}
			}
			return err
		}
		return nil
	}
	checkTableFunc := func(tf *TableFunc, alias string, colAliases []string) error {
		if tf == nil {
			return nil
		}
		if tf.Name != "GENERATE_SERIES" {
			return fmt.Errorf("%w: unsupported table function %q", ErrUnsupportedSQL, tf.Name)
		}
		if len(tf.Args) < 2 || len(tf.Args) > 4 {
			return fmt.Errorf("%w: generate_series requires 2 to 4 arguments, got %d", ErrSyntax, len(tf.Args))
		}
		maxCols := 1
		if tf.WithOrdinality {
			maxCols = 2
		}
		if len(colAliases) > maxCols {
			name := alias
			if name == "" {
				name = "generate_series"
			}
			return fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, maxCols, len(colAliases))
		}
		for _, arg := range tf.Args {
			if err := validateExprStatic(ctx, mgr, arg, localCTEs, seenViews); err != nil {
				return err
			}
		}
		return nil
	}
	if err := checkRel(sel.From.Name, sel.From.Subquery); err != nil {
		return err
	}
	if err := checkTableFunc(sel.From.TableFunc, sel.From.Alias, sel.From.ColumnAliases); err != nil {
		return err
	}
	if sel.Join != nil {
		if err := checkRel(sel.Join.Table, sel.Join.Subquery); err != nil {
			return err
		}
		if err := checkTableFunc(sel.Join.TableFunc, sel.Join.Alias, sel.Join.ColumnAliases); err != nil {
			return err
		}
	}
	for _, j := range sel.ExtraJoins {
		if j != nil {
			if err := checkRel(j.Table, j.Subquery); err != nil {
				return err
			}
			if err := checkTableFunc(j.TableFunc, j.Alias, j.ColumnAliases); err != nil {
				return err
			}
		}
	}
	for _, item := range sel.Select {
		if !item.Star {
			if err := validateExprStatic(ctx, mgr, item.Expr, localCTEs, seenViews); err != nil {
				return err
			}
		}
	}
	if err := validateExprStatic(ctx, mgr, sel.Where, localCTEs, seenViews); err != nil {
		return err
	}
	for _, g := range sel.GroupBy {
		if err := validateExprStatic(ctx, mgr, g, localCTEs, seenViews); err != nil {
			return err
		}
	}
	if err := validateExprStatic(ctx, mgr, sel.Having, localCTEs, seenViews); err != nil {
		return err
	}
	for _, ob := range sel.OrderBy {
		if err := validateExprStatic(ctx, mgr, ob.Expr, localCTEs, seenViews); err != nil {
			return err
		}
	}
	if err := validateExprStatic(ctx, mgr, sel.Limit, localCTEs, seenViews); err != nil {
		return err
	}
	if err := validateExprStatic(ctx, mgr, sel.Offset, localCTEs, seenViews); err != nil {
		return err
	}
	return nil
}

func validateExprStatic(ctx context.Context, mgr *collections.CollectionManager, e Expr, ctes map[string]bool, seenViews map[string]bool) error {
	if e == nil {
		return nil
	}
	switch n := e.(type) {
	case *BinaryExpr:
		if err := validateExprStatic(ctx, mgr, n.Left, ctes, seenViews); err != nil {
			return err
		}
		return validateExprStatic(ctx, mgr, n.Right, ctes, seenViews)
	case *UnaryExpr:
		return validateExprStatic(ctx, mgr, n.Child, ctes, seenViews)
	case *InExpr:
		if err := validateExprStatic(ctx, mgr, n.Child, ctes, seenViews); err != nil {
			return err
		}
		for _, item := range n.List {
			if err := validateExprStatic(ctx, mgr, item, ctes, seenViews); err != nil {
				return err
			}
		}
	case *BetweenExpr:
		if err := validateExprStatic(ctx, mgr, n.Child, ctes, seenViews); err != nil {
			return err
		}
		if err := validateExprStatic(ctx, mgr, n.Low, ctes, seenViews); err != nil {
			return err
		}
		return validateExprStatic(ctx, mgr, n.High, ctes, seenViews)
	case *LikeExpr:
		if err := validateExprStatic(ctx, mgr, n.Child, ctes, seenViews); err != nil {
			return err
		}
		return validateExprStatic(ctx, mgr, n.Pattern, ctes, seenViews)
	case *JSONPathExpr:
		return validateExprStatic(ctx, mgr, n.Target, ctes, seenViews)
	case *CastExpr:
		if _, err := normalizeCastTargetType(n.TargetType); err != nil {
			return err
		}
		return validateExprStatic(ctx, mgr, n.Expr, ctes, seenViews)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if err := validateExprStatic(ctx, mgr, elem, ctes, seenViews); err != nil {
				return err
			}
		}
	case *SubscriptExpr:
		if err := validateExprStatic(ctx, mgr, n.Target, ctes, seenViews); err != nil {
			return err
		}
		if lit, ok := n.Index.(*LiteralExpr); ok && !lit.Val.IsNullOrMissing() && lit.Val.Kind != query.KindInt64 && lit.Val.Kind != query.KindUint64 {
			return fmt.Errorf("treedb/sql: array subscript must be an integer, got %v", lit.Val.Kind)
		}
		return validateExprStatic(ctx, mgr, n.Index, ctes, seenViews)
	case *CaseExpr:
		if err := validateExprStatic(ctx, mgr, n.Operand, ctes, seenViews); err != nil {
			return err
		}
		for _, w := range n.Whens {
			if err := validateExprStatic(ctx, mgr, w.Cond, ctes, seenViews); err != nil {
				return err
			}
			if err := validateExprStatic(ctx, mgr, w.Result, ctes, seenViews); err != nil {
				return err
			}
		}
		return validateExprStatic(ctx, mgr, n.Else, ctes, seenViews)
	case *SubqueryExpr:
		return validateSelectExprsStatic(ctx, mgr, n.Query, ctes, seenViews)
	case *InSubqueryExpr:
		if err := validateExprStatic(ctx, mgr, n.Child, ctes, seenViews); err != nil {
			return err
		}
		return validateSelectExprsStatic(ctx, mgr, n.Query, ctes, seenViews)
	case *ExistsExpr:
		return validateSelectExprsStatic(ctx, mgr, n.Query, ctes, seenViews)
	case *WindowExpr:
		if n.Func != nil {
			for _, a := range n.Func.Args {
				if err := validateExprStatic(ctx, mgr, a, ctes, seenViews); err != nil {
					return err
				}
			}
		}
		if n.Over != nil {
			for _, p := range n.Over.PartitionBy {
				if err := validateExprStatic(ctx, mgr, p, ctes, seenViews); err != nil {
					return err
				}
			}
			for _, o := range n.Over.OrderBy {
				if err := validateExprStatic(ctx, mgr, o.Expr, ctes, seenViews); err != nil {
					return err
				}
			}
		}
	case *FuncExpr:
		for _, a := range n.Args {
			if err := validateExprStatic(ctx, mgr, a, ctes, seenViews); err != nil {
				return err
			}
		}
		switch n.Name {
		case "VERSION", "CURRENT_DATABASE", "CURRENT_USER", "SESSION_USER", "CURRENT_SCHEMA":
			if len(n.Args) != 0 {
				return fmt.Errorf("%w: %s takes no arguments", ErrUnsupportedSQL, n.Name)
			}
			return nil
		case "COUNT", "SUM", "AVG", "MIN", "MAX",
			"MATCH", "BM25_SCORE", "VECTOR_DISTANCE",
			"ROW_NUMBER", "RANK", "DENSE_RANK", "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE":
			return nil
		}
		dummyArgs := make([]*query.Expr, len(n.Args))
		for i := range dummyArgs {
			dummyArgs[i] = query.Field("_dummy")
		}
		if _, ok, err := lowerPGCatalogFunc(n.Name, dummyArgs, nil); ok {
			return err
		}
		_, err := query.CompileExpr(query.Call(n.Name, dummyArgs...), func(string) int { return 0 }, nil)
		return err
	}
	return nil
}

func inferCTASProjectionSchema(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sel *SelectStmt,
	params []ParamValue,
	outerCTEs map[string]ctasSourceSchema,
	seenViews map[string]bool,
) ([]string, []string, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if sel == nil {
		return nil, nil, fmt.Errorf("%w: nil SELECT statement", ErrSyntax)
	}
	cteSchemas := make(map[string]ctasSourceSchema, len(outerCTEs)+len(sel.With))
	for k, v := range outerCTEs {
		cteSchemas[k] = v
	}
	for _, cte := range sel.With {
		if cte == nil || cte.Query == nil {
			continue
		}
		cCols, cTypes, err := inferCTASProjectionSchema(ctx, mgr, cte.Query, params, cteSchemas, seenViews)
		if err != nil {
			return nil, nil, err
		}
		if len(cte.Columns) > 0 {
			if len(cte.Columns) != len(cCols) {
				return nil, nil, fmt.Errorf("%w: CTE %q column count mismatch", ErrSyntax, cte.Name)
			}
			cCols = append([]string(nil), cte.Columns...)
		}
		cteSchemas[cte.Name] = ctasSourceSchema{cols: cCols, types: cTypes}
	}

	var sources []ctasSourceSchema
	var sourceNames [][2]string // {alias, tableName} per source, for qualified stars
	sourceTypes := make(map[string]string)
	addSource := func(alias, tableName string, sc ctasSourceSchema) {
		sources = append(sources, sc)
		sourceNames = append(sourceNames, [2]string{alias, tableName})
		for i, col := range sc.cols {
			t := ""
			if i < len(sc.types) {
				t = sc.types[i]
			}
			if t == "" {
				continue
			}
			if _, exists := sourceTypes[col]; !exists {
				sourceTypes[col] = t
			}
			if alias != "" {
				sourceTypes[alias+"."+col] = t
			}
			if tableName != "" && tableName != alias {
				sourceTypes[tableName+"."+col] = t
			}
			if tableName != "" && !strings.Contains(tableName, ".") {
				sourceTypes["public."+tableName+"."+col] = t
			}
		}
		if alias != "" {
			if _, exists := sourceTypes[alias+"._id"]; !exists {
				sourceTypes[alias+"._id"] = "TEXT"
			}
		}
		if tableName != "" && tableName != alias {
			if _, exists := sourceTypes[tableName+"._id"]; !exists {
				sourceTypes[tableName+"._id"] = "TEXT"
			}
		}
		if tableName != "" && !strings.Contains(tableName, ".") {
			if _, exists := sourceTypes["public."+tableName+"._id"]; !exists {
				sourceTypes["public."+tableName+"._id"] = "TEXT"
			}
		}
	}

	hasStar := false
	for _, item := range sel.Select {
		if item.Star {
			hasStar = true
			break
		}
	}
	// Non-extended SELECT * against a real collection compiles via compileSelectWithDatabase,
	// which expands declared RowSchema columns when present (or 0 columns for explicit
	// zero-column tables), and projects (_id, _doc) for schemaless collections.
	nativeStar := false
	nativeZeroCols := false
	var nativeRowSchema *collections.RowSchema
	if hasStar && !sel.HasExtended && sel.From.Subquery == nil && sel.From.Name != "" && !isVirtualCatalogTable(sel.From.Name) {
		if _, isCTE := cteSchemas[sel.From.Name]; !isCTE {
			if _, isView, vErr := lookupView(ctx, mgr, sel.From.Name); vErr == nil && !isView {
				if col, cErr := mgr.OpenCollection(sel.From.Name); cErr == nil {
					meta := col.Meta()
					if isExplicitZeroColumnTable(meta) {
						nativeZeroCols = true
					} else if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
						nativeRowSchema = meta.Options.RowSchema
					} else {
						nativeStar = true
					}
				} else {
					nativeStar = true
				}
			}
		}
	}

	resolveTableRef := func(name string, sub *SelectStmt, tf *TableFunc, alias string, colAliases []string) error {
		if tf != nil {
			if tf.Name != "GENERATE_SERIES" {
				return fmt.Errorf("%w: unsupported table function %q", ErrUnsupportedSQL, tf.Name)
			}
			if len(tf.Args) < 2 || len(tf.Args) > 4 {
				return fmt.Errorf("%w: generate_series requires 2 to 4 arguments, got %d", ErrSyntax, len(tf.Args))
			}
			gsCols := generateSeriesColumnNamesW7(tf, alias, colAliases)
			if len(colAliases) > len(gsCols) {
				tname := alias
				if tname == "" {
					tname = "generate_series"
				}
				return fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, tname, len(gsCols), len(colAliases))
			}
			gsTypes := make([]string, len(gsCols))
			gsTypes[0] = inferGenerateSeriesCTASTypeW7(tf)
			for i := 1; i < len(gsTypes); i++ {
				gsTypes[i] = "BIGINT"
			}
			tableName := ""
			if alias == "" {
				tableName = strings.ToLower(tf.Name)
			}
			addSource(alias, tableName, ctasSourceSchema{
				cols:  gsCols,
				types: gsTypes,
			})
			return nil
		}
		if sub != nil {
			sCols, sTypes, err := inferCTASProjectionSchema(ctx, mgr, sub, params, cteSchemas, seenViews)
			if err != nil {
				return err
			}
			if len(colAliases) > 0 {
				if len(colAliases) > len(sCols) {
					tname := alias
					if tname == "" {
						tname = "subquery"
					}
					return fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, tname, len(sCols), len(colAliases))
				}
				renamed := append([]string(nil), sCols...)
				copy(renamed, colAliases)
				sCols = renamed
			}
			addSource(alias, "", ctasSourceSchema{cols: sCols, types: sTypes})
			return nil
		}
		if name == "" {
			return nil
		}
		if sc, ok := cteSchemas[name]; ok {
			addSource(alias, name, sc)
			return nil
		}
		col, err := mgr.OpenCollection(name)
		if err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				if viewSQL, isView, vErr := lookupView(ctx, mgr, name); vErr == nil && isView {
					if seenViews[name] {
						return fmt.Errorf("%w: cyclic view reference %q", ErrUnsupportedSQL, name)
					}
					nextSeen := make(map[string]bool, len(seenViews)+1)
					for k, v := range seenViews {
						nextSeen[k] = v
					}
					nextSeen[name] = true
					vStmt, pErr := Parse(viewSQL)
					if pErr != nil {
						return pErr
					}
					vSel, ok := vStmt.(*SelectStmt)
					if !ok {
						return fmt.Errorf("treedb/sql: view %q does not contain a SELECT statement", name)
					}
					vCols, vTypes, vInferErr := inferCTASProjectionSchema(ctx, mgr, vSel, nil, nil, nextSeen)
					if vInferErr != nil {
						return vInferErr
					}
					addSource(alias, name, ctasSourceSchema{cols: vCols, types: vTypes})
					return nil
				}
				if catCols, ok := VirtualCatalogColumns(ctx, mgr, name); ok {
					sCols := make([]string, len(catCols))
					sTypes := make([]string, len(catCols))
					for i, cc := range catCols {
						sCols[i] = cc.Name
						sTypes[i] = pgOIDToCTASName(cc.OID)
					}
					addSource(alias, name, ctasSourceSchema{cols: sCols, types: sTypes})
					return nil
				}
			}
			return err
		}
		meta := col.Meta()
		isBSONSource := normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat) == collections.DocumentFormatBSON
		if isBSONSource {
			sourceTypes[ctasBSONSourceKey] = "1"
		}
		if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
			hasID := false
			for _, rc := range meta.Options.RowSchema.Columns {
				if rc.Name == "_id" {
					hasID = true
					break
				}
			}
			extra := 0
			if !hasID {
				extra = 1
			}
			sCols := make([]string, 0, len(meta.Options.RowSchema.Columns)+extra)
			sTypes := make([]string, 0, len(meta.Options.RowSchema.Columns)+extra)
			if !hasID {
				sCols = append(sCols, "_id")
				sTypes = append(sTypes, "TEXT")
			}
			for _, rc := range meta.Options.RowSchema.Columns {
				sCols = append(sCols, rc.Name)
				colTypeName := rowColTypeToCTASName(rc.Type)
				if rc.ArrayElementType != "" {
					colTypeName = rc.ArrayElementType + "[]"
				}
				sTypes = append(sTypes, colTypeName)
			}
			addSource(alias, name, ctasSourceSchema{cols: sCols, types: sTypes})
			return nil
		}
		typedByName := make(map[string]string)
		if layout, layoutErr := collections.ResolveTypedStorageLayout(meta); layoutErr == nil && layout.Enabled {
			for _, f := range layout.Fields {
				if t := typedFieldTypeToCTASName(string(f.ValueType)); t != "" {
					if f.Name != "" {
						typedByName[f.Name] = t
					}
					if f.Path != "" {
						typedByName[f.Path] = t
					}
				}
			}
		}
		if decl := DeclaredSchemaColumns(meta); len(decl) > 0 {
			hasID := false
			for _, d := range decl {
				if d == "_id" {
					hasID = true
					break
				}
			}
			extra := 0
			if !hasID {
				extra = 1
			}
			sCols := make([]string, 0, len(decl)+extra)
			sTypes := make([]string, 0, len(decl)+extra)
			if !hasID {
				sCols = append(sCols, "_id")
				sTypes = append(sTypes, "TEXT")
			}
			for _, d := range decl {
				t := typedByName[d]
				if t == "" && isBSONSource && d != "_id" {
					t = ctasTypeByteaArray
				}
				sCols = append(sCols, d)
				sTypes = append(sTypes, t)
			}
			addSource(alias, name, ctasSourceSchema{cols: sCols, types: sTypes})
			return nil
		}
		if hasStar && !nativeStar {
			sCols, err := discoverSchemalessCollectionFields(ctx, col)
			if err != nil {
				return err
			}
			sTypes := make([]string, len(sCols))
			fieldType := ctasTypeMixed
			if isBSONSource {
				fieldType = ctasTypeByteaArray
			}
			for i, c := range sCols {
				if c == "_id" {
					sTypes[i] = "TEXT"
				} else {
					sTypes[i] = fieldType
				}
			}
			addSource(alias, name, ctasSourceSchema{cols: sCols, types: sTypes})
			return nil
		}
		addSource(alias, name, ctasSourceSchema{
			cols:  []string{"_id", "_doc"},
			types: []string{"TEXT", "TEXT"},
		})
		return nil
	}

	if err := resolveTableRef(sel.From.Name, sel.From.Subquery, sel.From.TableFunc, sel.From.Alias, sel.From.ColumnAliases); err != nil {
		return nil, nil, err
	}
	if sel.Join != nil {
		if err := resolveTableRef(sel.Join.Table, sel.Join.Subquery, sel.Join.TableFunc, sel.Join.Alias, sel.Join.ColumnAliases); err != nil {
			return nil, nil, err
		}
	}
	for _, j := range sel.ExtraJoins {
		if j == nil {
			continue
		}
		if err := resolveTableRef(j.Table, j.Subquery, j.TableFunc, j.Alias, j.ColumnAliases); err != nil {
			return nil, nil, err
		}
	}
	if sel.Unnest != nil {
		uCol := sel.Unnest.Alias
		if uCol == "" {
			uCol = sel.Unnest.Path
		}
		uType := ctasTypeMixed
		if sourceTypes[ctasBSONSourceKey] != "" {
			uType = ctasTypeByteaArray
		} else if pt, ok := lookupCTASSourceType(sourceTypes, sel.Unnest.Path); ok && pt == ctasTypeByteaArray {
			uType = ctasTypeByteaArray
		} else if sel.Unnest.Path != "" {
			parts := strings.Split(sel.Unnest.Path, ".")
			for i := 1; i < len(parts); i++ {
				if pt, ok := lookupCTASSourceType(sourceTypes, strings.Join(parts[:i], ".")); ok && pt == ctasTypeByteaArray {
					uType = ctasTypeByteaArray
					break
				}
			}
		}
		if uCol != "" {
			addSource("", "", ctasSourceSchema{cols: []string{uCol}, types: []string{uType}})
		}
	}

	var outCols []string
	var outTypes []string
	for i, item := range sel.Select {
		if q, isQual := starQualifier(item); isQual {
			matched := -1
			for si, names := range sourceNames {
				if sourceMatchesStarQualifier(q, names[0], names[1]) {
					if matched >= 0 {
						return nil, nil, fmt.Errorf("treedb/sql: table reference %q is ambiguous", q)
					}
					matched = si
				}
			}
			if matched < 0 {
				return nil, nil, missingFromClauseEntryError(q)
			}
			sc := sources[matched]
			for j, c := range sc.cols {
				outCols = append(outCols, c)
				if j < len(sc.types) {
					outTypes = append(outTypes, sc.types[j])
				} else {
					outTypes = append(outTypes, "")
				}
			}
			continue
		}
		if item.Star {
			if nativeZeroCols {
				continue
			}
			if nativeRowSchema != nil {
				for _, rc := range nativeRowSchema.Columns {
					outCols = append(outCols, rc.Name)
					colTypeName := rowColTypeToCTASName(rc.Type)
					if rc.ArrayElementType != "" {
						colTypeName = rc.ArrayElementType + "[]"
					}
					outTypes = append(outTypes, colTypeName)
				}
				continue
			}
			if nativeStar {
				outCols = append(outCols, "_id", "_doc")
				outTypes = append(outTypes, "TEXT", "TEXT")
				continue
			}
			for _, sc := range sources {
				for j, c := range sc.cols {
					outCols = append(outCols, c)
					if j < len(sc.types) {
						outTypes = append(outTypes, sc.types[j])
					} else {
						outTypes = append(outTypes, "")
					}
				}
			}
			continue
		}
		name := item.Alias
		if name == "" {
			name = defaultExprName(item.Expr, fmt.Sprintf("col%d", i))
		}
		var exprErr error
		t := inferCTASExprType(ctx, mgr, item.Expr, sourceTypes, params, cteSchemas, seenViews, &exprErr)
		if exprErr != nil {
			return nil, nil, exprErr
		}
		outCols = append(outCols, name)
		outTypes = append(outTypes, t)
	}
	return outCols, outTypes, nil
}

func lookupCTASSourceType(sourceTypes map[string]string, path string) (string, bool) {
	if t, ok := sourceTypes[path]; ok {
		return t, true
	}
	if len(path) > 7 && strings.EqualFold(path[:7], "public.") {
		if t, ok := sourceTypes["public."+path[7:]]; ok {
			return t, true
		}
	}
	return "", false
}

func inferCTASExprType(
	ctx context.Context,
	mgr *collections.CollectionManager,
	e Expr,
	sourceTypes map[string]string,
	params []ParamValue,
	cteSchemas map[string]ctasSourceSchema,
	seenViews map[string]bool,
	errOut *error,
) string {
	if e == nil || (errOut != nil && *errOut != nil) {
		return ""
	}
	switch n := e.(type) {
	case *IdentExpr:
		p := n.Path()
		if t, ok := lookupCTASSourceType(sourceTypes, p); ok {
			if t == "" {
				if sourceTypes[ctasBSONSourceKey] != "" && p != "_id" {
					return ctasTypeByteaArray
				}
				return ctasTypeMixed
			}
			return t
		}
		if p == "_id" {
			return "TEXT"
		}
		// Check whether any containing prefix (e.g. "payload" or "x.payload"
		// for "payload.bin" / "x.payload.bin") carries a BSON requirement from
		// a derived table, CTE, or view.
		for i := 1; i < len(n.Parts); i++ {
			prefix := strings.Join(n.Parts[:i], ".")
			if pt, ok := lookupCTASSourceType(sourceTypes, prefix); ok && pt == ctasTypeByteaArray {
				return ctasTypeByteaArray
			}
		}
		// Untyped document fields and unresolved nested field paths (e.g. payload.n)
		// have dynamic runtime types; preserve BSON storage when sourced from a
		// BSON collection, or lossless document fallback otherwise.
		if sourceTypes[ctasBSONSourceKey] != "" {
			return ctasTypeByteaArray
		}
		return ctasTypeMixed
	case *LiteralExpr:
		switch n.Val.Kind {
		case query.KindInt64:
			return "BIGINT"
		case query.KindUint64:
			return "UBIGINT"
		case query.KindFloat64:
			return "DOUBLE"
		case query.KindBool:
			return "BOOL"
		case query.KindString, query.KindDateTime, query.KindObjectID:
			return "TEXT"
		case query.KindBytes:
			return "BYTEA"
		case query.KindArray, query.KindObject:
			return "JSON"
		default:
			return ""
		}
	case *ParamExpr:
		if n.Index >= 0 && n.Index < len(params) {
			return inferCTASExprType(ctx, mgr, &LiteralExpr{Val: params[n.Index].Val}, sourceTypes, params, cteSchemas, seenViews, errOut)
		}
		return ""
	case *CastExpr:
		// Walk the operand first so view cycles or missing relations inside
		// wrapped subqueries are surfaced even though the cast fixes the type.
		_ = inferCTASExprType(ctx, mgr, n.Expr, sourceTypes, params, cteSchemas, seenViews, errOut)
		norm, err := normalizeCastTargetType(n.TargetType)
		if err != nil {
			return ""
		}
		if strings.HasSuffix(norm, "[]") {
			base := norm
			for strings.HasSuffix(base, "[]") {
				base = strings.TrimSuffix(base, "[]")
			}
			if base == "BYTEA" {
				return ctasTypeByteaArray
			}
			return "JSON"
		}
		switch {
		case norm == "INT2" || norm == "INT4" || norm == "INT64" || norm == "OID":
			return "BIGINT"
		case norm == "FLOAT4" || norm == "FLOAT64" || strings.HasPrefix(norm, "NUMERIC("):
			return "DOUBLE"
		case norm == "BOOL":
			return "BOOL"
		case norm == "BYTEA":
			return "BYTEA"
		default:
			return "TEXT"
		}
	case *ArrayExpr:
		for _, elem := range n.Elements {
			et := inferCTASExprType(ctx, mgr, elem, sourceTypes, params, cteSchemas, seenViews, errOut)
			if et == "BYTEA" || et == ctasTypeByteaArray {
				return ctasTypeByteaArray
			}
		}
		return "JSON"
	case *SubscriptExpr:
		return inferCTASSubscriptType(ctx, mgr, n, sourceTypes, params, cteSchemas, seenViews, errOut)
	case *UnaryExpr:
		switch n.Op {
		case query.OpNot, query.OpIsNull, query.OpIsNotNull, query.OpExists:
			return "BOOL"
		case query.OpBitNot:
			t := inferCTASExprType(ctx, mgr, n.Child, sourceTypes, params, cteSchemas, seenViews, errOut)
			if t == "BIGINT" || t == "UBIGINT" {
				return t
			}
			return ctasTypeMixed
		case query.OpNeg:
			t := inferCTASExprType(ctx, mgr, n.Child, sourceTypes, params, cteSchemas, seenViews, errOut)
			if t == "BIGINT" || t == "UBIGINT" {
				return ctasTypeMixed
			}
			return t
		default:
			_ = inferCTASExprType(ctx, mgr, n.Child, sourceTypes, params, cteSchemas, seenViews, errOut)
			return ctasTypeMixed
		}
	case *BinaryExpr:
		switch n.Op {
		case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte,
			query.OpIsDistinctFrom, query.OpIsNotDistinctFrom,
			query.OpAnd, query.OpOr,
			query.OpRegexMatch, query.OpRegexIMatch, query.OpRegexNotMatch, query.OpRegexNotIMatch,
			query.OpTextSearchMatch,
			query.OpJSONBContains, query.OpJSONBContainedBy,
			query.OpJSONBExists, query.OpJSONBExistsAny, query.OpJSONBExistsAll:
			return "BOOL"
		case query.OpJSONBDeletePath, query.OpJSONBConcat:
			return "JSON"
		case query.OpDiv, query.OpPow:
			_ = inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			_ = inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			return "DOUBLE"
		case query.OpBitShiftLeft, query.OpBitShiftRight:
			lt := inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			_ = inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			if lt == "BIGINT" || lt == "UBIGINT" {
				return lt
			}
			return ctasTypeMixed
		case query.OpBitAnd, query.OpBitOr, query.OpBitXor:
			lt := inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			rt := inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			if lt == "BIGINT" && rt == "BIGINT" {
				return "BIGINT"
			}
			if lt == "UBIGINT" && rt == "UBIGINT" {
				return "UBIGINT"
			}
			return ctasTypeMixed
		case query.OpConcat:
			lt := inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			rt := inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			if lt == ctasTypeByteaArray || rt == ctasTypeByteaArray {
				return ctasTypeByteaArray
			}
			if lt == "JSON" || rt == "JSON" || lt == ctasTypeMixed || rt == ctasTypeMixed {
				return ctasTypeMixed
			}
			return "TEXT"
		case query.OpAdd, query.OpSub, query.OpMul, query.OpMod:
			lt := inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			rt := inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			if lt == ctasTypeMixed || rt == ctasTypeMixed || lt == ctasTypeByteaArray || rt == ctasTypeByteaArray {
				return ctasTypeMixed
			}
			if lt == "DOUBLE" || rt == "DOUBLE" {
				return "DOUBLE"
			}
			if (lt == "BIGINT" && rt == "UBIGINT") || (lt == "UBIGINT" && rt == "BIGINT") {
				return ctasTypeMixed
			}
			if (n.Op == query.OpAdd || n.Op == query.OpSub || n.Op == query.OpMul) && (lt == "UBIGINT" || rt == "UBIGINT") {
				return ctasTypeMixed
			}
			if lt == "UBIGINT" && rt == "UBIGINT" {
				return "UBIGINT"
			}
			if lt == "BIGINT" && rt == "BIGINT" {
				return "BIGINT"
			}
			if lt == "BIGINT" || rt == "BIGINT" || lt == "UBIGINT" || rt == "UBIGINT" {
				return ctasTypeMixed
			}
			return ctasTypeMixed
		default:
			_ = inferCTASExprType(ctx, mgr, n.Left, sourceTypes, params, cteSchemas, seenViews, errOut)
			_ = inferCTASExprType(ctx, mgr, n.Right, sourceTypes, params, cteSchemas, seenViews, errOut)
			return ctasTypeMixed
		}
	case *InExpr, *BetweenExpr, *LikeExpr, *ExistsExpr, *InSubqueryExpr:
		return "BOOL"
	case *FuncExpr:
		switch n.Name {
		case "COUNT", "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "STRLEN", "OCTET_LENGTH", "BIT_LENGTH", "ARRAY_LENGTH", "STRPOS", "POSITION", "ASCII", "EXTRACT":
			return "BIGINT"
		case "JSON_EXTRACT":
			bsonRequired := sourceTypes[ctasBSONSourceKey] != ""
			for i, a := range n.Args {
				at := inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut)
				if i == 0 && at == ctasTypeByteaArray {
					bsonRequired = true
				}
			}
			if bsonRequired {
				return ctasTypeByteaArray
			}
			return ctasTypeMixed
		case "MAKE_ARRAY":
			for _, a := range n.Args {
				et := inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut)
				if et == "BYTEA" || et == ctasTypeByteaArray {
					return ctasTypeByteaArray
				}
			}
			return "JSON"
		case "MAKE_OBJECT":
			for i := 1; i < len(n.Args); i += 2 {
				et := inferCTASExprType(ctx, mgr, n.Args[i], sourceTypes, params, cteSchemas, seenViews, errOut)
				if et == "BYTEA" || et == ctasTypeByteaArray {
					return ctasTypeByteaArray
				}
			}
			return "JSON"
		case "COND":
			if len(n.Args) >= 3 {
				_ = inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
				branchTypes := make([]string, 0, 2)
				if t := inferCTASExprType(ctx, mgr, n.Args[1], sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					branchTypes = append(branchTypes, t)
				}
				if t := inferCTASExprType(ctx, mgr, n.Args[2], sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					branchTypes = append(branchTypes, t)
				}
				return unifyCTASBranchTypes(branchTypes)
			}
			return ctasTypeMixed
		case "SIGN":
			if len(n.Args) > 0 {
				t := inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
				if t == ctasTypeMixed {
					return ctasTypeMixed
				}
				if t == "DOUBLE" {
					return "DOUBLE"
				}
				if t == "BIGINT" || t == "UBIGINT" {
					return "BIGINT"
				}
			}
			return "DOUBLE"
		case "MOD", "DIV":
			if len(n.Args) == 2 {
				lt := inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
				rt := inferCTASExprType(ctx, mgr, n.Args[1], sourceTypes, params, cteSchemas, seenViews, errOut)
				if lt == ctasTypeByteaArray || rt == ctasTypeByteaArray {
					return ctasTypeByteaArray
				}
				if lt == ctasTypeMixed || rt == ctasTypeMixed {
					return ctasTypeMixed
				}
				if lt == "DOUBLE" || rt == "DOUBLE" {
					return "DOUBLE"
				}
				if (lt == "BIGINT" && rt == "UBIGINT") || (lt == "UBIGINT" && rt == "BIGINT") {
					return ctasTypeMixed
				}
				if lt == "UBIGINT" && rt == "UBIGINT" {
					return "UBIGINT"
				}
				if lt == "BIGINT" && rt == "BIGINT" {
					return "BIGINT"
				}
				if lt == "BIGINT" || rt == "BIGINT" || lt == "UBIGINT" || rt == "UBIGINT" {
					return ctasTypeMixed
				}
			}
			return ""
		case "AVG", "SQRT", "LN", "LOG", "EXP", "PI", "SIN", "COS", "TAN", "POWER", "POW", "DEGREES", "RADIANS":
			return "DOUBLE"
		case "CEIL", "CEILING", "FLOOR", "TRUNC":
			if len(n.Args) > 0 {
				if t := inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					return t
				}
			}
			return "DOUBLE"
		case "ROUND":
			if len(n.Args) > 0 {
				t := inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
				if len(n.Args) >= 2 && (t == "BIGINT" || t == "UBIGINT") {
					if prec, ok := evalCTASConstInt(n.Args[1], params); ok && prec >= 0 {
						// Nonnegative precision preserves the original integer unchanged.
						return t
					}
					// Negative or dynamic precision ROUND can widen BIGINT->UBIGINT or UBIGINT->DOUBLE.
					return ctasTypeMixed
				}
				if t != "" {
					return t
				}
			}
			return "DOUBLE"
		case "LOWER", "UPPER", "CONCAT", "CONCAT_WS", "TRIM", "BTRIM", "LTRIM", "RTRIM", "RTRIM_SPACES", "SUBSTRING", "SUBSTR", "REPLACE", "REGEXP_REPLACE", "LEFT", "RIGHT", "REPEAT", "REVERSE", "LPAD", "RPAD", "SPLIT_PART", "INITCAP", "CHR", "MD5", "DATE_TRUNC", "JSON_TEXT", "CURRENT_DATABASE", "VERSION", "CURRENT_USER", "SESSION_USER", "CURRENT_SCHEMA", "PG_TYPEOF":
			return "TEXT"
		case "ABS":
			if len(n.Args) > 0 {
				t := inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
				if t == "BIGINT" {
					return "UBIGINT"
				}
				return t
			}
			return ""
		case "SUM":
			if len(n.Args) > 0 {
				if inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut) == "DOUBLE" {
					return "DOUBLE"
				}
			}
			// SUM over integer inputs can widen to uint64 or float64 on overflow.
			return ctasTypeMixed
		case "MIN", "MAX", "NULLIF":
			if len(n.Args) > 0 {
				return inferCTASExprType(ctx, mgr, n.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			return ""
		case "ARRAY_SUBSCRIPT":
			if len(n.Args) >= 1 {
				for _, a := range n.Args[1:] {
					_ = inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut)
				}
				return inferCTASArrayElemTypeAtDepth(ctx, mgr, n.Args[0], 1, sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			return ctasTypeMixed
		case "COALESCE", "GREATEST", "LEAST":
			branchTypes := make([]string, 0, len(n.Args))
			for _, a := range n.Args {
				if t := inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					branchTypes = append(branchTypes, t)
				}
			}
			return unifyCTASBranchTypes(branchTypes)
		default:
			hasBSON := false
			for _, a := range n.Args {
				if inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut) == ctasTypeByteaArray {
					hasBSON = true
				}
			}
			if hasBSON {
				return ctasTypeByteaArray
			}
			return ctasTypeMixed
		}
	case *WindowExpr:
		if n.Func == nil {
			return ""
		}
		switch n.Func.Name {
		case "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE", "COUNT":
			return "BIGINT"
		case "PERCENT_RANK", "CUME_DIST", "AVG":
			return "DOUBLE"
		case "SUM":
			if len(n.Func.Args) > 0 {
				if inferCTASExprType(ctx, mgr, n.Func.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut) == "DOUBLE" {
					return "DOUBLE"
				}
			}
			// Window SUM over integer inputs can widen to uint64 or float64 on overflow.
			return ctasTypeMixed
		case "MIN", "MAX", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
			if len(n.Func.Args) > 0 {
				return inferCTASExprType(ctx, mgr, n.Func.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			return ""
		case "LAG", "LEAD":
			var branchTypes []string
			if len(n.Func.Args) > 0 {
				if t := inferCTASExprType(ctx, mgr, n.Func.Args[0], sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					branchTypes = append(branchTypes, t)
				}
			}
			if len(n.Func.Args) >= 3 {
				if t := inferCTASExprType(ctx, mgr, n.Func.Args[2], sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
					branchTypes = append(branchTypes, t)
				}
			}
			return unifyCTASBranchTypes(branchTypes)
		default:
			return inferCTASExprType(ctx, mgr, n.Func, sourceTypes, params, cteSchemas, seenViews, errOut)
		}
	case *CaseExpr:
		branchTypes := make([]string, 0, len(n.Whens)+1)
		for _, w := range n.Whens {
			if t := inferCTASExprType(ctx, mgr, w.Result, sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
				branchTypes = append(branchTypes, t)
			}
		}
		if t := inferCTASExprType(ctx, mgr, n.Else, sourceTypes, params, cteSchemas, seenViews, errOut); t != "" {
			branchTypes = append(branchTypes, t)
		}
		return unifyCTASBranchTypes(branchTypes)
	case *JSONPathExpr:
		targetType := inferCTASExprType(ctx, mgr, n.Target, sourceTypes, params, cteSchemas, seenViews, errOut)
		if n.AsText {
			return "TEXT"
		}
		if targetType == ctasTypeByteaArray || sourceTypes[ctasBSONSourceKey] != "" {
			return ctasTypeByteaArray
		}
		return ctasTypeMixed
	case *SubqueryExpr:
		if n.Query != nil {
			_, sTypes, err := inferCTASProjectionSchema(ctx, mgr, n.Query, params, cteSchemas, seenViews)
			if err != nil {
				if errOut != nil && *errOut == nil {
					*errOut = err
				}
				return ""
			}
			if len(sTypes) > 0 {
				return sTypes[0]
			}
		}
		return ""
	default:
		return ""
	}
}

func unifyCTASBranchTypes(types []string) string {
	unified := ""
	hasMixed := false
	hasBytea := false
	for _, t := range types {
		if t == "" {
			continue
		}
		if t == ctasTypeByteaArray {
			return ctasTypeByteaArray
		}
		if t == "BYTEA" {
			hasBytea = true
		}
		if t == ctasTypeMixed {
			hasMixed = true
			continue
		}
		if unified == "" {
			unified = t
			continue
		}
		if unified != t {
			hasMixed = true
		}
	}
	if hasMixed {
		if hasBytea {
			return ctasTypeByteaArray
		}
		return ctasTypeMixed
	}
	return unified
}

func normCastScalarToCTASName(norm string) string {
	if strings.HasSuffix(norm, "[]") {
		return "JSON"
	}
	switch {
	case norm == "INT2" || norm == "INT4" || norm == "INT64" || norm == "OID":
		return "BIGINT"
	case norm == "FLOAT4" || norm == "FLOAT64" || strings.HasPrefix(norm, "NUMERIC("):
		return "DOUBLE"
	case norm == "BOOL":
		return "BOOL"
	case norm == "BYTEA":
		return "BYTEA"
	default:
		return "TEXT"
	}
}

func inferCTASSubscriptType(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sub *SubscriptExpr,
	sourceTypes map[string]string,
	params []ParamValue,
	cteSchemas map[string]ctasSourceSchema,
	seenViews map[string]bool,
	errOut *error,
) string {
	var indices []Expr
	var cur Expr = sub
	for {
		s, ok := cur.(*SubscriptExpr)
		if !ok {
			break
		}
		indices = append(indices, s.Index)
		cur = s.Target
	}
	for i := len(indices) - 1; i >= 0; i-- {
		idx, ok := evalCTASConstInt(indices[i], params)
		if !ok || idx < 1 {
			return inferCTASArrayElemTypeAtDepth(ctx, mgr, cur, i+1, sourceTypes, params, cteSchemas, seenViews, errOut)
		}
		switch arr := cur.(type) {
		case *ArrayExpr:
			if idx <= int64(len(arr.Elements)) {
				cur = arr.Elements[idx-1]
				continue
			}
		case *FuncExpr:
			if arr.Name == "MAKE_ARRAY" && idx <= int64(len(arr.Args)) {
				cur = arr.Args[idx-1]
				continue
			}
		case *LiteralExpr:
			if arr.Val.Kind == query.KindArray && idx <= int64(len(arr.Val.Elems)) {
				cur = &LiteralExpr{Val: arr.Val.Elems[idx-1]}
				continue
			}
		}
		return inferCTASArrayElemTypeAtDepth(ctx, mgr, cur, i+1, sourceTypes, params, cteSchemas, seenViews, errOut)
	}
	return inferCTASExprType(ctx, mgr, cur, sourceTypes, params, cteSchemas, seenViews, errOut)
}

func inferCTASArrayElemTypeAtDepth(
	ctx context.Context,
	mgr *collections.CollectionManager,
	target Expr,
	depth int,
	sourceTypes map[string]string,
	params []ParamValue,
	cteSchemas map[string]ctasSourceSchema,
	seenViews map[string]bool,
	errOut *error,
) string {
	if target == nil || depth <= 0 || (errOut != nil && *errOut != nil) {
		return ""
	}
	switch n := target.(type) {
	case *CastExpr:
		norm, err := normalizeCastTargetType(n.TargetType)
		if err != nil {
			return ""
		}
		if !strings.HasSuffix(norm, "[]") {
			return ""
		}
		base := norm
		for strings.HasSuffix(base, "[]") {
			base = strings.TrimSuffix(base, "[]")
		}
		scalarType := normCastScalarToCTASName(base)
		arrayType := "JSON"
		mixedType := ctasTypeMixed
		if scalarType == "BYTEA" {
			arrayType = ctasTypeByteaArray
			mixedType = ctasTypeByteaArray
		}
		// Runtime array casts strip all [] suffixes and preserve the input array's
		// dimensionality, so infer shape from the cast operand rather than suffix count.
		switch inner := n.Expr.(type) {
		case *ArrayExpr:
			_ = inferCTASArrayElemTypeAtDepth(ctx, mgr, inner, depth, sourceTypes, params, cteSchemas, seenViews, errOut)
			hasNested, hasScalar, hasUnknown := ctasArrayShapeAtDepth(ctx, mgr, inner, depth, sourceTypes, params, cteSchemas, seenViews, errOut)
			if hasUnknown || (hasNested && hasScalar) {
				return mixedType
			}
			if hasNested {
				return arrayType
			}
			return scalarType
		case *LiteralExpr:
			if inner.Val.Kind == query.KindArray {
				hasNested, hasScalar, hasUnknown := ctasArrayShapeAtDepth(ctx, mgr, inner, depth, sourceTypes, params, cteSchemas, seenViews, errOut)
				if hasUnknown || (hasNested && hasScalar) {
					return mixedType
				}
				if hasNested {
					return arrayType
				}
				return scalarType
			}
			if inner.Val.Kind == query.KindString {
				hasNested, hasScalar, hasUnknown := ctasPGArrayStringShapeAtDepth(inner.Val.AsString(), depth)
				if hasUnknown || (hasNested && hasScalar) {
					return mixedType
				}
				if hasNested {
					return arrayType
				}
				return scalarType
			}
			return mixedType
		default:
			_ = inferCTASExprType(ctx, mgr, n.Expr, sourceTypes, params, cteSchemas, seenViews, errOut)
			return mixedType
		}
	case *ArrayExpr:
		branchTypes := make([]string, 0, len(n.Elements))
		for _, elem := range n.Elements {
			var t string
			if depth == 1 {
				t = inferCTASExprType(ctx, mgr, elem, sourceTypes, params, cteSchemas, seenViews, errOut)
			} else {
				t = inferCTASArrayElemTypeAtDepth(ctx, mgr, elem, depth-1, sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			if t != "" {
				branchTypes = append(branchTypes, t)
			}
		}
		return unifyCTASBranchTypes(branchTypes)
	case *LiteralExpr:
		if n.Val.Kind != query.KindArray {
			return ""
		}
		branchTypes := make([]string, 0, len(n.Val.Elems))
		for _, elem := range n.Val.Elems {
			if elem.IsNullOrMissing() {
				continue
			}
			var t string
			if depth == 1 {
				t = inferCTASExprType(ctx, mgr, &LiteralExpr{Val: elem}, sourceTypes, params, cteSchemas, seenViews, errOut)
			} else {
				t = inferCTASArrayElemTypeAtDepth(ctx, mgr, &LiteralExpr{Val: elem}, depth-1, sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			if t != "" {
				branchTypes = append(branchTypes, t)
			}
		}
		return unifyCTASBranchTypes(branchTypes)
	case *FuncExpr:
		switch n.Name {
		case "ARRAY_SUBSCRIPT":
			if len(n.Args) >= 1 {
				for _, a := range n.Args[1:] {
					_ = inferCTASExprType(ctx, mgr, a, sourceTypes, params, cteSchemas, seenViews, errOut)
				}
				return inferCTASArrayElemTypeAtDepth(ctx, mgr, n.Args[0], depth+1, sourceTypes, params, cteSchemas, seenViews, errOut)
			}
			return ctasTypeMixed
		case "MAKE_ARRAY":
			branchTypes := make([]string, 0, len(n.Args))
			for _, elem := range n.Args {
				var t string
				if depth == 1 {
					t = inferCTASExprType(ctx, mgr, elem, sourceTypes, params, cteSchemas, seenViews, errOut)
				} else {
					t = inferCTASArrayElemTypeAtDepth(ctx, mgr, elem, depth-1, sourceTypes, params, cteSchemas, seenViews, errOut)
				}
				if t != "" {
					branchTypes = append(branchTypes, t)
				}
			}
			return unifyCTASBranchTypes(branchTypes)
		default:
			if targetType := inferCTASExprType(ctx, mgr, target, sourceTypes, params, cteSchemas, seenViews, errOut); targetType == ctasTypeByteaArray {
				return ctasTypeByteaArray
			}
			return ctasTypeMixed
		}
	default:
		if targetType := inferCTASExprType(ctx, mgr, target, sourceTypes, params, cteSchemas, seenViews, errOut); targetType == ctasTypeByteaArray {
			return ctasTypeByteaArray
		}
		return ctasTypeMixed
	}
}

func ctasPGArrayStringShapeAtDepth(s string, targetDepth int) (hasNested, hasScalar, hasUnknown bool) {
	if targetDepth <= 0 {
		return false, false, true
	}
	isSpace := func(b byte) bool {
		return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\f' || b == '\v'
	}
	i := 0
	for i < len(s) && isSpace(s[i]) {
		i++
	}
	if i >= len(s) || s[i] != '{' {
		return false, false, true
	}
	curDepth := 0
	seenRoot := false
	for i < len(s) {
		for i < len(s) && isSpace(s[i]) {
			i++
		}
		if i >= len(s) {
			break
		}
		switch s[i] {
		case '{':
			if seenRoot && curDepth == 0 {
				return false, false, true
			}
			if curDepth == targetDepth {
				hasNested = true
			}
			curDepth++
			seenRoot = true
			i++
		case '}':
			if curDepth <= 0 {
				return false, false, true
			}
			curDepth--
			i++
			if curDepth == 0 {
				for i < len(s) && isSpace(s[i]) {
					i++
				}
				if i < len(s) {
					return false, false, true
				}
				return hasNested, hasScalar, false
			}
		case ',':
			if curDepth <= 0 {
				return false, false, true
			}
			i++
		case '"':
			if curDepth <= 0 {
				return false, false, true
			}
			i++
			closed := false
			for i < len(s) {
				if s[i] == '\\' {
					i += 2
					if i > len(s) {
						return false, false, true
					}
					continue
				}
				if s[i] == '"' {
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return false, false, true
			}
			if curDepth == targetDepth {
				hasScalar = true
			}
		default:
			if curDepth <= 0 {
				return false, false, true
			}
			start := i
			hasEscape := false
			for i < len(s) && s[i] != ',' && s[i] != '}' && s[i] != '{' {
				if s[i] == '\\' {
					hasEscape = true
					i += 2
					if i > len(s) {
						return false, false, true
					}
					continue
				}
				i++
			}
			if i < len(s) && s[i] == '{' {
				return false, false, true
			}
			end := i
			for end > start && isSpace(s[end-1]) {
				end--
			}
			if curDepth == targetDepth && end > start {
				tok := s[start:end]
				if hasEscape || !strings.EqualFold(tok, "NULL") {
					hasScalar = true
				}
			}
		}
	}
	if curDepth != 0 || !seenRoot {
		return false, false, true
	}
	return hasNested, hasScalar, false
}

func evalCTASConstInt(expr Expr, params []ParamValue) (int64, bool) {
	switch n := expr.(type) {
	case *LiteralExpr:
		switch n.Val.Kind {
		case query.KindInt64:
			return n.Val.I64, true
		case query.KindUint64:
			if n.Val.U64 <= math.MaxInt64 {
				return int64(n.Val.U64), true
			}
		}
	case *ParamExpr:
		if n.Index >= 0 && n.Index < len(params) {
			return evalCTASConstInt(&LiteralExpr{Val: params[n.Index].Val}, params)
		}
	case *UnaryExpr:
		if n.Op == query.OpNeg {
			if v, ok := evalCTASConstInt(n.Child, params); ok && v != math.MinInt64 {
				return -v, true
			}
		}
	}
	return 0, false
}

func ctasArrayShapeAtDepth(
	ctx context.Context,
	mgr *collections.CollectionManager,
	expr Expr,
	depth int,
	sourceTypes map[string]string,
	params []ParamValue,
	cteSchemas map[string]ctasSourceSchema,
	seenViews map[string]bool,
	errOut *error,
) (hasNestedArray bool, hasScalar bool, hasUnknown bool) {
	if expr == nil || depth <= 0 {
		return false, false, false
	}
	switch n := expr.(type) {
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if depth == 1 {
				switch e := elem.(type) {
				case *ArrayExpr:
					hasNestedArray = true
				case *LiteralExpr:
					if e.Val.Kind == query.KindArray {
						hasNestedArray = true
					} else if !e.Val.IsNullOrMissing() {
						hasScalar = true
					}
				case *CastExpr:
					if norm, err := normalizeCastTargetType(e.TargetType); err == nil && strings.HasSuffix(norm, "[]") {
						hasNestedArray = true
					} else {
						hasScalar = true
					}
				default:
					et := inferCTASExprType(ctx, mgr, elem, sourceTypes, params, cteSchemas, seenViews, errOut)
					switch et {
					case "BIGINT", "UBIGINT", "DOUBLE", "BOOL", "TEXT", "BYTEA":
						hasScalar = true
					default:
						hasUnknown = true
					}
				}
			} else {
				hn, hs, hu := ctasArrayShapeAtDepth(ctx, mgr, elem, depth-1, sourceTypes, params, cteSchemas, seenViews, errOut)
				hasNestedArray = hasNestedArray || hn
				hasScalar = hasScalar || hs
				hasUnknown = hasUnknown || hu
			}
		}
	case *LiteralExpr:
		if n.Val.Kind != query.KindArray {
			return false, false, false
		}
		for _, elem := range n.Val.Elems {
			if elem.IsNullOrMissing() {
				continue
			}
			if depth == 1 {
				if elem.Kind == query.KindArray {
					hasNestedArray = true
				} else {
					hasScalar = true
				}
			} else {
				hn, hs, hu := ctasArrayShapeAtDepth(ctx, mgr, &LiteralExpr{Val: elem}, depth-1, sourceTypes, params, cteSchemas, seenViews, errOut)
				hasNestedArray = hasNestedArray || hn
				hasScalar = hasScalar || hs
				hasUnknown = hasUnknown || hu
			}
		}
	default:
		hasUnknown = true
	}
	return hasNestedArray, hasScalar, hasUnknown
}

// ExecDropTable executes a parsed DROP TABLE [IF EXISTS] statement against mgr.
func ExecDropTable(ctx context.Context, mgr *collections.CollectionManager, stmt *DropTableStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil DROP TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Name) {
		return fmt.Errorf("treedb/sql: cannot drop reserved collection %q", stmt.Name)
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
	if err != nil {
		return err
	}
	defer unlock()
	if err := checkNoIncomingForeignKeysInTx(mgr, nil, stmt.Name, "drop"); err != nil {
		return err
	}
	dropped, err := mgr.DropCollection(stmt.Name)
	if err != nil {
		return err
	}
	if dropped {
		resetTableSerialSequences(mgr, stmt.Name)
		_ = deleteTableColumnUserTypes(ctx, mgr, stmt.Name)
		cleanupDroppedTablePartitionMeta(ctx, mgr, stmt.Name)
		_ = dropTriggersForTable(ctx, mgr, stmt.Name)
		tempTableOwnerMu.Lock()
		delete(tempTableOwners, makeTableLockKey(mgr, stmt.Name))
		tempTableOwnerMu.Unlock()
	}
	if !dropped && !stmt.IfExists {
		return fmt.Errorf("%w: table %q does not exist", collections.ErrCollectionNotFound, stmt.Name)
	}
	return nil
}

// execDropOwnedTempTable drops a temporary table only if the table lock confirms
// it is still owned by the exact creation token recorded when this connection
// created it. If another connection dropped and recreated the table (as either a
// permanent table or another connection's temporary table), it is left untouched.
func execDropOwnedTempTable(ctx context.Context, mgr *collections.CollectionManager, name string, ownerToken uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil || name == "" || ownerToken == 0 {
		return nil
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, name)
	if err != nil {
		return err
	}
	defer unlock()

	key := makeTableLockKey(mgr, name)
	tempTableOwnerMu.Lock()
	curToken, ok := tempTableOwners[key]
	if !ok || curToken != ownerToken {
		tempTableOwnerMu.Unlock()
		return nil
	}
	tempTableOwnerMu.Unlock()

	dropped, err := mgr.DropCollection(name)
	if err != nil {
		return err
	}
	if dropped {
		resetTableSerialSequences(mgr, name)
		_ = deleteTableColumnUserTypes(ctx, mgr, name)
		cleanupDroppedTablePartitionMeta(ctx, mgr, name)
	}
	tempTableOwnerMu.Lock()
	if tempTableOwners[key] == ownerToken {
		delete(tempTableOwners, key)
	}
	tempTableOwnerMu.Unlock()
	return nil
}

// ExecCreateIndex executes a parsed CREATE [UNIQUE|TEXT|VECTOR] INDEX statement against mgr.
func ExecCreateIndex(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateIndexStmt) error {
	return execCreateIndexWithBarrier(ctx, mgr, stmt, true)
}

func execCreateIndexWithBarrier(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateIndexStmt, acquireBarrier bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil CREATE INDEX statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: cannot create index on reserved collection %q", stmt.Table)
	}
	if acquireBarrier {
		unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
		if err != nil {
			return err
		}
		defer unlockBarrier()
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return err
	}
	meta := col.Meta()
	if stmt, err = withDefaultIndexName(mgr, stmt, meta); err != nil {
		return err
	}

	switch stmt.Kind {
	case IndexKindBTree:
		var (
			valueType  collections.IndexValueType
			hasValType bool
			sparse     bool
			multiKey   bool
			ttlSecs    *int64
		)
		for _, opt := range stmt.Options {
			if opt.IsList {
				return fmt.Errorf("treedb/sql: CREATE INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "value_type":
				switch strings.ToLower(strings.TrimSpace(opt.Value)) {
				case "string":
					valueType = collections.IndexValueString
				case "bool":
					valueType = collections.IndexValueBool
				case "int64":
					valueType = collections.IndexValueInt64
				case "double":
					valueType = collections.IndexValueDouble
				case "bson-ordered-v2", "bson_ordered_v2":
					valueType = collections.IndexValueBSONOrderedV2
				default:
					return fmt.Errorf("treedb/sql: unsupported index value_type %q", opt.Value)
				}
				hasValType = true
			case "sparse":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				sparse = v
			case "multi_key":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				multiKey = v
			case "expire_after_seconds":
				v, err := parseDDLNonNegativeInt64(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				ttlSecs = &v
			default:
				return fmt.Errorf("treedb/sql: unsupported CREATE INDEX option %q", opt.Key)
			}
		}

		components := make([]collections.IndexComponent, len(stmt.Columns))
		for i, c := range stmt.Columns {
			dir := collections.IndexDirectionAscending
			if c.Desc {
				dir = collections.IndexDirectionDescending
			}
			components[i] = collections.IndexComponent{
				Field:     c.Column,
				Direction: dir,
			}
		}

		if !hasValType {
			valueType = collections.IndexValueBSONOrderedV2
			if len(components) == 1 && components[0].Direction == collections.IndexDirectionAscending && meta.Options.RowSchema != nil {
				for _, rc := range meta.Options.RowSchema.Columns {
					if rc.Name == components[0].Field {
						switch rc.Type {
						case collections.RowColInt64:
							valueType = collections.IndexValueInt64
						case collections.RowColFloat64:
							valueType = collections.IndexValueDouble
						case collections.RowColBool:
							valueType = collections.IndexValueBool
						case collections.RowColString:
							valueType = collections.IndexValueString
						}
						break
					}
				}
			}
		}

		def := collections.IndexDefinition{
			Name:               stmt.Name,
			Field:              components[0].Field,
			ValueType:          valueType,
			Unique:             stmt.Unique,
			MultiKey:           multiKey,
			Sparse:             sparse,
			ExpireAfterSeconds: ttlSecs,
		}
		if valueType == collections.IndexValueBSONOrderedV2 || len(components) > 1 || components[0].Direction == collections.IndexDirectionDescending {
			def.Components = components
		}
		if stmt.Where != nil {
			pf, err := compileSQLPartialIndexFilter(stmt.Where, stmt.Table, meta.Options.RowSchema, nil)
			if err != nil {
				return fmt.Errorf("treedb/sql: CREATE INDEX WHERE predicate: %w", err)
			}
			def.PartialFilter = pf
		}
		if stmt.IfNotExists {
			for _, existing := range meta.Indexes {
				if existing.Name == stmt.Name {
					return nil
				}
			}
		}
		if _, err := col.CreateIndex(def); err != nil {
			return err
		}
		return nil

	case IndexKindText:
		if stmt.Where != nil {
			return fmt.Errorf("%w: WHERE partial index predicate is only supported on B-tree indexes", ErrUnsupportedSQL)
		}
		if stmt.Unique {
			return fmt.Errorf("%w: TEXT index cannot be UNIQUE", ErrSyntax)
		}
		fields := make([]collections.TextIndexField, len(stmt.Columns))
		for i, c := range stmt.Columns {
			if c.Desc {
				return fmt.Errorf("%w: TEXT index column %q cannot specify DESC", ErrSyntax, c.Column)
			}
			fields[i] = collections.TextIndexField{Field: c.Column, Weight: 1.0}
		}
		def := collections.TextIndexDefinition{
			Name:   stmt.Name,
			Fields: fields,
		}
		for _, opt := range stmt.Options {
			if opt.IsList {
				return fmt.Errorf("treedb/sql: CREATE TEXT INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "analyzer":
				def.Analyzer = collections.TextAnalyzer(strings.ToLower(strings.TrimSpace(opt.Value)))
			case "store_positions":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.StorePositions = v
			case "store_offsets":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.StoreOffsets = v
			case "max_token_bytes":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				if def.AnalyzerOptions == nil {
					def.AnalyzerOptions = &collections.TextAnalyzerOptions{}
				}
				def.AnalyzerOptions.MaxTokenBytes = n
			case "version":
				def.Version = collections.TextIndexVersion(strings.ToLower(strings.TrimSpace(opt.Value)))
			default:
				return fmt.Errorf("treedb/sql: unsupported CREATE TEXT INDEX option %q", opt.Key)
			}
		}
		if stmt.IfNotExists {
			for _, existing := range meta.TextIndexes {
				if existing.Name == stmt.Name {
					return nil
				}
			}
		}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			return err
		}
		return nil

	case IndexKindVector:
		if stmt.Where != nil {
			return fmt.Errorf("%w: WHERE partial index predicate is only supported on B-tree indexes", ErrUnsupportedSQL)
		}
		if stmt.Unique {
			return fmt.Errorf("%w: VECTOR index cannot be UNIQUE", ErrSyntax)
		}
		if len(stmt.Columns) != 1 {
			return fmt.Errorf("%w: VECTOR index requires exactly one column, got %d", ErrSyntax, len(stmt.Columns))
		}
		if stmt.Columns[0].Desc {
			return fmt.Errorf("%w: VECTOR index column %q cannot specify DESC", ErrSyntax, stmt.Columns[0].Column)
		}
		def := collections.VectorIndexDefinition{
			Name:   stmt.Name,
			Field:  stmt.Columns[0].Column,
			Metric: collections.VectorMetricCosine,
		}
		hasDim := false
		for _, opt := range stmt.Options {
			if opt.Key == "quantization" || opt.Key == "quantized" {
				qDefs, err := parseDDLVectorQuantizationOption(opt)
				if err != nil {
					return err
				}
				def.QuantizedIndexes = qDefs
				continue
			}
			if opt.IsList {
				return fmt.Errorf("treedb/sql: CREATE VECTOR INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "dimensions", "dim", "vector_dim":
				if hasDim {
					return fmt.Errorf("treedb/sql: duplicate dimension option %q in CREATE VECTOR INDEX", opt.Key)
				}
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.Dimensions = n
				hasDim = true
			case "metric":
				m, err := parseDDLVectorMetric(opt.Value)
				if err != nil {
					return err
				}
				def.Metric = m
			case "strategy":
				def.Strategy = collections.VectorIndexStrategy(strings.ToLower(strings.TrimSpace(opt.Value)))
			case "m":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.M = n
			case "ef_construction":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.EfConstruction = n
			case "ef_search":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.EfSearch = n
			case "online_delta_max_vectors":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return err
				}
				def.OnlineDeltaMaxVectors = n
			default:
				return fmt.Errorf("treedb/sql: unsupported CREATE VECTOR INDEX option %q", opt.Key)
			}
		}
		if len(def.QuantizedIndexes) > 0 && def.Strategy == "" {
			def.Strategy = collections.VectorIndexStrategyColumnGraph
		}
		if def.Dimensions <= 0 {
			if layout, layoutErr := collections.ResolveTypedStorageLayout(meta); layoutErr == nil {
				for _, f := range layout.Fields {
					if (f.Name == def.Field || f.Path == def.Field) && f.VectorDims > 0 {
						def.Dimensions = f.VectorDims
						break
					}
				}
			}
			if def.Dimensions <= 0 && meta.Options.ColumnSidecars != nil {
				for _, c := range meta.Options.ColumnSidecars.Columns {
					if (c.Name == def.Field || c.Path == def.Field) && c.VectorDims > 0 {
						def.Dimensions = c.VectorDims
						break
					}
				}
			}
		}
		if len(def.QuantizedIndexes) > 0 && def.Strategy == "" {
			def.Strategy = collections.VectorIndexStrategyColumnGraph
		}
		if def.Dimensions <= 0 {
			return fmt.Errorf("treedb/sql: CREATE VECTOR INDEX %q requires WITH (dimensions = N)", stmt.Name)
		}
		if stmt.IfNotExists {
			for _, existing := range meta.VectorIndexes {
				if existing.Name == stmt.Name {
					return nil
				}
			}
		}
		if _, err := col.CreateVectorIndex(def); err != nil {
			return err
		}
		return nil

	default:
		return fmt.Errorf("%w: unsupported index kind", ErrUnsupportedSQL)
	}
}

// ListTables returns sorted metadata for all collections in mgr for SHOW TABLES.
func ListTables(ctx context.Context, mgr *collections.CollectionManager) ([]TableInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if mgr == nil {
		return nil, errors.New("treedb/sql: nil CollectionManager")
	}
	metas, err := mgr.ListCollections()
	if err != nil {
		return nil, err
	}
	slices.SortFunc(metas, func(a, b collections.CollectionMeta) int {
		return strings.Compare(a.Name, b.Name)
	})

	out := make([]TableInfo, 0, len(metas))
	for _, meta := range metas {
		if isReservedInternalCollection(meta.Name) || strings.HasPrefix(meta.Name, "__treedb_sql_alter_") {
			continue
		}
		var summary collections.StorageLayoutSummary
		if col, openErr := mgr.OpenCollection(meta.Name); openErr == nil {
			summary = col.StorageLayoutSummary()
		} else {
			summary = fallbackStorageLayoutSummary(meta)
		}
		out = append(out, TableInfo{
			Name:              meta.Name,
			Engine:            collections.InferCollectionEngine(meta),
			PrimaryLayout:     summary.PrimaryLayout,
			DocumentFormat:    summary.DocumentFormat,
			HasColumnSidecars: summary.HasColumnSidecars,
			IndexCount:        int64(len(meta.Indexes) + len(meta.TextIndexes) + len(meta.VectorIndexes)),
		})
	}
	return out, nil
}

func fallbackStorageLayoutSummary(meta collections.CollectionMeta) collections.StorageLayoutSummary {
	engine := collections.InferCollectionEngine(meta)
	docFmt := meta.Options.DocumentFormat
	if docFmt == collections.DocumentFormatDefault {
		switch engine {
		case collections.EngineDocument, collections.EngineRow, collections.EngineHybrid:
			if meta.Options.Engine != collections.EngineDefault {
				docFmt = collections.DocumentFormatTemplateV1
			} else {
				docFmt = collections.DocumentFormatJSON
			}
		default:
			docFmt = collections.DocumentFormatJSON
		}
	}
	summary := collections.StorageLayoutSummary{
		Engine:         engine,
		PrimaryLayout:  collections.PrimaryLayoutRow,
		DocumentFormat: docFmt,
	}
	if meta.Options.PrimaryLayout == collections.PrimaryLayoutColumnShredded {
		summary.PrimaryLayout = collections.PrimaryLayoutColumnShredded
	}
	if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil && layout.Enabled {
		if layout.RetainedPayload == collections.ColumnRetainedPayloadFull {
			summary.PrimaryLayout = collections.PrimaryLayoutRow
			summary.HasColumnSidecars = true
		} else {
			summary.PrimaryLayout = collections.PrimaryLayoutColumnShredded
		}
	} else if meta.Options.ColumnSidecars != nil {
		summary.PrimaryLayout = collections.PrimaryLayoutRow
		summary.HasColumnSidecars = true
	}
	return summary
}

// ExecDropIndex executes a parsed DROP INDEX [IF EXISTS] idx ON tbl statement.
func ExecDropIndex(ctx context.Context, mgr *collections.CollectionManager, stmt *DropIndexStmt) error {
	if stmt != nil && (stmt.Table == "" || len(stmt.ExtraNames) > 0) {
		return fmt.Errorf("%w: DROP INDEX without ON table_name requires a database/sql connection rather than ExecDropIndex", ErrUnsupportedSQL)
	}
	return execDropIndexWithBarrier(ctx, mgr, stmt, true)
}

func execDropIndexWithBarrier(ctx context.Context, mgr *collections.CollectionManager, stmt *DropIndexStmt, acquireBarrier bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil DROP INDEX statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: cannot drop index on reserved collection %q", stmt.Table)
	}
	if acquireBarrier {
		unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
		if err != nil {
			return err
		}
		defer unlockBarrier()
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		if stmt.IfExists && errors.Is(err, collections.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	meta := col.Meta()
	for _, idx := range meta.Indexes {
		if idx.Name == stmt.Name {
			_, err := col.DropIndex(stmt.Name)
			return err
		}
	}
	for _, idx := range meta.VectorIndexes {
		if idx.Name == stmt.Name {
			_, err := col.DropVectorIndex(stmt.Name)
			return err
		}
	}
	for _, idx := range meta.TextIndexes {
		if idx.Name == stmt.Name {
			_, err := col.DropTextIndex(stmt.Name)
			return err
		}
	}
	if stmt.IfExists {
		return nil
	}
	return fmt.Errorf("%w: index %q does not exist on table %q", collections.ErrIndexNotFound, stmt.Name, stmt.Table)
}

// ExecTruncateTable executes TRUNCATE [TABLE] tbl by deleting all rows in chunks
// while preserving the collection schema, options, and indexes.
func ExecTruncateTable(ctx context.Context, mgr *collections.CollectionManager, stmt *TruncateTableStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil TRUNCATE TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: cannot truncate reserved collection %q", stmt.Table)
	}
	unlock, err := acquireTableReadLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return err
	}
	if err := checkNoIncomingForeignKeysInTx(mgr, nil, stmt.Table, "truncate"); err != nil {
		return err
	}
	const chunkSize = 1024
	var ids [][]byte
	policy := col.RLSPolicy()
	if policy.Enabled {
		p, ok := collections.PrincipalFromContext(ctx)
		if !ok {
			return collections.ErrRLSMissingPrincipal
		}
		if !p.AllowBypass {
			return fmt.Errorf("%w: TRUNCATE TABLE on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, stmt.Table)
		}
		cp, cErr := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: stmt.Table,
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if cErr != nil {
			return cErr
		}
		res, eErr := cp.Execute(ctx)
		if eErr != nil {
			return eErr
		}
		ids = make([][]byte, len(res.Rows))
		for i, r := range res.Rows {
			ids[i] = []byte(r.Values[0].AsString())
		}
	} else {
		_, err = col.ScanDocumentIDsFunc(math.MaxInt, func(id []byte) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			cp := make([]byte, len(id))
			copy(cp, id)
			ids = append(ids, cp)
			return true, nil
		})
		if err != nil {
			return err
		}
	}
	for start := 0; start < len(ids); start += chunkSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := start + chunkSize
		if end > len(ids) {
			end = len(ids)
		}
		if policy.Enabled {
			if _, err := col.DeleteBatchContext(ctx, ids[start:end]); err != nil {
				return err
			}
		} else {
			if _, err := col.DeleteBatch(ids[start:end]); err != nil {
				return err
			}
		}
	}
	resetTableSerialSequences(mgr, stmt.Table)
	return nil
}

// ExecAlterTableAddColumn executes ALTER TABLE tbl ADD [COLUMN] col type [NULL | NOT NULL].
func ExecAlterTableAddColumn(ctx context.Context, mgr *collections.CollectionManager, stmt *AlterTableAddColumnStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil ALTER TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: cannot alter reserved collection %q", stmt.Table)
	}
	if err := rejectAlterOnPartitionedTable(mgr, stmt.Table); err != nil {
		return err
	}
	colDef := stmt.Column
	if colDef.Name == "" || colDef.Name == "_doc" || colDef.Name == "_score" {
		return fmt.Errorf("treedb/sql: invalid or reserved column name %q", colDef.Name)
	}
	if strings.ContainsAny(colDef.Name, ".\\\x00") {
		return fmt.Errorf("treedb/sql: column name %q cannot contain '.', '\\', or NUL characters", colDef.Name)
	}
	mc, err := mapSQLColumnTypeWithMgr(mgr, colDef)
	if err != nil {
		return err
	}
	if colDef.Name == "_id" && (mc.rowType != collections.RowColString || mc.isJSON || mc.isVector) {
		return fmt.Errorf("treedb/sql: declared column %q must have type TEXT (got %s)", colDef.Name, colDef.TypeName)
	}

	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return err
	}
	defer unlockBarrier()

	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return err
	}
	meta := col.Meta()
	engine := collections.InferCollectionEngine(meta)

	// Typed column tables (ENGINE = column/vector) and collections with typed-column
	// sidecars or vector indexes cannot be altered via RowSchema staging/RenameCollection,
	// so fail closed before treating RowSchema == nil as a schemaless no-op.
	if meta.Options.ColumnSidecars != nil || len(meta.VectorIndexes) > 0 || engine == collections.EngineColumn || engine == collections.EngineVector {
		return fmt.Errorf("%w: ALTER TABLE ADD COLUMN is not supported on typed column tables or tables with column sidecars or vector indexes", ErrUnsupportedSQL)
	}

	// Document collections without a strict RowSchema still persist declared
	// column order in Options.DeclaredColumns so positional INSERT stays in sync.
	// Explicitly empty ENGINE = row tables (CREATE TABLE t () ENGINE = row)
	// promote to a strict RowSchema when their first column is added.
	rowSchema := meta.Options.RowSchema
	if rowSchema == nil {
		if isExplicitZeroColumnTable(meta) && engine == collections.EngineRow {
			rowSchema = &collections.RowSchema{}
		} else {
			if colDef.Name == "_id" {
				return fmt.Errorf("treedb/sql: declared column \"_id\" is only supported on tables with a strict row schema (ENGINE = row or template_v1 ENGINE = hybrid)")
			}
			if colDef.AutoIncrement {
				return fmt.Errorf("treedb/sql: SERIAL/auto-increment constraint on column %q is not supported on ENGINE = document (use ENGINE = row or template_v1 ENGINE = hybrid)", colDef.Name)
			}
			if colDef.GeneratedExpr != "" {
				return fmt.Errorf("treedb/sql: GENERATED ALWAYS AS (...) STORED column %q is not supported on ENGINE = document (use ENGINE = row or template_v1 ENGINE = hybrid)", colDef.Name)
			}
			if !colDef.Nullable {
				return fmt.Errorf("treedb/sql: NOT NULL constraint on column %q is not supported on ENGINE = document (use ENGINE = row or template_v1 ENGINE = hybrid)", colDef.Name)
			}
			colUT, isUserType, uErr := lookupUserTypeForColumnDef(mgr, colDef)
			if uErr != nil {
				return uErr
			}
			var domainDefault query.Value
			hasDomainDefault := false
			if isUserType && colUT.Kind == UserTypeDomain {
				docNonEmpty := false
				if _, sErr := col.ScanDocumentIDsFunc(1, func(_ []byte) (bool, error) {
					docNonEmpty = true
					return false, nil
				}); sErr != nil {
					return sErr
				}
				if docNonEmpty {
					dv, dErr := evalDomainDefaultQueryValueAndValidate(colUT, mgr)
					if dErr != nil {
						return dErr
					}
					if !dv.IsNullOrMissing() {
						domainDefault = dv
						hasDomainDefault = true
					}
				}
			}
			if err := execAlterDocumentTableAddColumnWithDefault(ctx, mgr, col, meta, stmt.Table, colDef.Name, hasDomainDefault, domainDefault); err != nil {
				return err
			}
			return addTableColumnUserType(ctx, mgr, stmt.Table, colDef)
		}
	}

	if engine == collections.EngineRow && mc.isVector && colDef.VectorDims > 0 {
		return fmt.Errorf("%w: fixed-dimension VECTOR(%d) on column %q is not supported by ENGINE = row", ErrUnsupportedSQL, colDef.VectorDims, colDef.Name)
	}
	for _, existing := range rowSchema.Columns {
		if existing.Name == colDef.Name {
			return fmt.Errorf("treedb/sql: duplicate column %q in table %q", colDef.Name, stmt.Table)
		}
		if colDef.Name == "_id" && existing.PrimaryKey && existing.Name != "_id" {
			return fmt.Errorf("treedb/sql: declared column \"_id\" cannot be combined with separate PRIMARY KEY column %q", existing.Name)
		}
	}

	// Check whether table has any existing rows (honoring RLS authorization).
	policy := col.RLSPolicy()
	nonEmpty := false
	if policy.Enabled {
		p, ok := collections.PrincipalFromContext(ctx)
		if !ok {
			return collections.ErrRLSMissingPrincipal
		}
		if !p.AllowBypass {
			return fmt.Errorf("%w: ALTER TABLE ADD COLUMN on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, stmt.Table)
		}
		cp, cErr := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: stmt.Table,
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
			Limit:          1,
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if cErr != nil {
			return cErr
		}
		res, eErr := cp.Execute(ctx)
		if eErr != nil {
			return eErr
		}
		nonEmpty = len(res.Rows) > 0
	} else {
		_, err = col.ScanDocumentIDsFunc(1, func(_ []byte) (bool, error) {
			nonEmpty = true
			return false, nil
		})
		if err != nil {
			return err
		}
	}
	if !colDef.Nullable && !colDef.AutoIncrement && colDef.GeneratedExpr == "" && nonEmpty {
		return fmt.Errorf("treedb/sql: cannot add NOT NULL column %q without default to non-empty table %q", colDef.Name, stmt.Table)
	}

	colUT, isUserType, uErr := lookupUserTypeForColumnDef(mgr, colDef)
	if uErr != nil {
		return uErr
	}

	// Build updated CollectionMeta with extended RowSchema.
	oldCols := rowSchema.Columns
	newCols := make([]collections.RowColumnDef, len(oldCols)+1)
	copy(newCols, oldCols)
	newCols[len(oldCols)] = collections.RowColumnDef{
		Name:             colDef.Name,
		Type:             mc.rowType,
		Nullable:         colDef.Nullable,
		AutoIncrement:    colDef.AutoIncrement,
		ArrayElementType: mc.arrayElemType,
		GeneratedExpr:    colDef.GeneratedExpr,
	}
	var domainBackfillRV collections.RowValue
	hasDomainBackfill := false
	if nonEmpty && colDef.GeneratedExpr == "" && isUserType && colUT.Kind == UserTypeDomain {
		rv, dErr := evalDomainDefaultAndValidate(colUT, newCols[len(oldCols)], mgr)
		if dErr != nil {
			return dErr
		}
		domainBackfillRV = rv
		hasDomainBackfill = true
	}
	newSchema := &collections.RowSchema{
		Columns:              newCols,
		OrderedPrimaryKeyIDs: rowSchema.OrderedPrimaryKeyIDs,
		CheckConstraints:     slices.Clone(rowSchema.CheckConstraints),
		ForeignKeys:          slices.Clone(rowSchema.ForeignKeys),
	}
	if err := collections.ValidateRowSchema(newSchema); err != nil {
		return err
	}
	if err := validateRowSchemaGeneratedCols(stmt.Table, newSchema); err != nil {
		return err
	}

	// If non-empty, read all existing rows before rebuilding the collection metadata.
	var savedIDs [][]byte
	var savedRows [][]collections.RowValue
	if nonEmpty {
		postProj := make([]query.NamedExpr, 0, len(oldCols)+1)
		postProj = append(postProj, query.NamedExpr{Name: "_id", Expr: query.Field("_id")})
		for _, c := range oldCols {
			postProj = append(postProj, query.NamedExpr{Name: c.Name, Expr: query.Field(c.Name)})
		}
		cp, err := query.Compile(col, mgr, query.QueryPlan{
			CollectionName: stmt.Table,
			PostProject:    postProj,
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			return err
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			return err
		}
		savedIDs = make([][]byte, len(res.Rows))
		savedRows = make([][]collections.RowValue, len(res.Rows))
		for rIdx, r := range res.Rows {
			idStr := r.Values[0].AsString()
			savedIDs[rIdx] = []byte(idStr)
			rowVals := make([]collections.RowValue, len(newCols))
			for cIdx, c := range oldCols {
				rv, convErr := queryValueToRowValueForCol(r.Values[cIdx+1], c)
				if convErr != nil {
					return convErr
				}
				rowVals[cIdx] = rv
			}
			if colDef.Name == "_id" {
				rowVals[len(oldCols)] = collections.RowString(idStr)
			} else if colDef.AutoIncrement {
				rowVals[len(oldCols)] = collections.RowInt64(int64(rIdx + 1))
			} else if colDef.GeneratedExpr != "" {
				gv, gErr := evalGeneratedColForBackfill(stmt.Table, newSchema, len(oldCols), rowVals)
				if gErr != nil {
					return gErr
				}
				if isUserType {
					var vErr error
					gv, vErr = validateGeneratedColUserType(colUT, newCols[len(oldCols)], gv)
					if vErr != nil {
						return vErr
					}
				}
				rowVals[len(oldCols)] = gv
			} else if hasDomainBackfill {
				rowVals[len(oldCols)] = domainBackfillRV
			} else {
				rowVals[len(oldCols)] = collections.RowNull()
			}
			savedRows[rIdx] = rowVals
		}
	}

	// Stage the new schema in a temporary collection and atomically swap it into
	// place via RenameCollection so the original table is never destroyed before
	// the replacement is durably populated.
	var tempName string
	for attempt := 0; attempt < 32; attempt++ {
		cand := fmt.Sprintf("__treedb_sql_alter_%d_%d", time.Now().UnixNano(), alterTempSeq.Add(1))
		tempMeta := meta
		tempMeta.Name = cand
		tempMeta.Options.RowSchema = newSchema
		if meta.Options.DeclaredColumns != nil {
			extended := append(append([]string(nil), (*meta.Options.DeclaredColumns)...), colDef.Name)
			tempMeta.Options.DeclaredColumns = &extended
		}
		_, existed, cErr := mgr.CreateCollectionWithStatus(tempMeta)
		if cErr != nil {
			return cErr
		}
		if !existed {
			tempName = cand
			break
		}
	}
	if tempName == "" {
		return fmt.Errorf("treedb/sql: failed to allocate staging collection for ALTER TABLE %q", stmt.Table)
	}
	published := false
	defer func() {
		if !published {
			_, _ = mgr.DropCollection(tempName)
		}
	}()

	tempCol, err := mgr.OpenCollection(tempName)
	if err != nil {
		return err
	}
	if policy.Enabled {
		// Apply RLS policy to the staging collection BEFORE inserting any rows so
		// another connection cannot read protected tenant data during migration.
		tempCol.SetRLSPolicy(policy)
	}
	if len(savedIDs) > 0 {
		const chunkSize = 1024
		for start := 0; start < len(savedIDs); start += chunkSize {
			if err := ctx.Err(); err != nil {
				return err
			}
			end := start + chunkSize
			if end > len(savedIDs) {
				end = len(savedIDs)
			}
			if _, err := tempCol.InsertRowBatchContext(ctx, savedIDs[start:end], savedRows[start:end]); err != nil {
				return err
			}
		}
	}
	if err := mgr.RenameCollection(tempName, stmt.Table, true); err != nil {
		if errors.Is(err, collections.ErrRenameCollectionUnsupported) {
			return fmt.Errorf("%w: %v", ErrUnsupportedSQL, err)
		}
		return err
	}
	published = true
	if colDef.AutoIncrement {
		initColumnSerialSequence(mgr, stmt.Table, colDef.Name, int64(len(savedIDs)))
	}
	if policy.Enabled {
		if newCol, oErr := mgr.OpenCollection(stmt.Table); oErr == nil {
			newCol.SetRLSPolicy(policy)
		}
	}
	if err := addTableColumnUserType(ctx, mgr, stmt.Table, colDef); err != nil {
		return err
	}
	return nil
}

func execAlterDocumentTableAddColumn(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	meta collections.CollectionMeta,
	table string,
	colName string,
) error {
	return execAlterDocumentTableAddColumnWithDefault(ctx, mgr, col, meta, table, colName, false, query.NullValue())
}

func execAlterDocumentTableAddColumnWithDefault(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	meta collections.CollectionMeta,
	table string,
	colName string,
	hasDefault bool,
	defaultVal query.Value,
) error {
	var existingDeclared []string
	if meta.Options.DeclaredColumns != nil {
		existingDeclared = *meta.Options.DeclaredColumns
	}
	for _, existing := range existingDeclared {
		if existing == colName {
			return fmt.Errorf("treedb/sql: duplicate column %q in table %q", colName, table)
		}
	}

	policy := col.RLSPolicy()
	if policy.Enabled {
		p, ok := collections.PrincipalFromContext(ctx)
		if !ok {
			return collections.ErrRLSMissingPrincipal
		}
		if !p.AllowBypass {
			return fmt.Errorf("%w: ALTER TABLE ADD COLUMN on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, table)
		}
	}

	// Read all existing document IDs (honoring RLS) and copy raw payloads
	// losslessly across all formats: BSON/JSON bytes are copied bit-for-bit,
	// and template-v1 stored documents are re-enveloped as self-contained
	// TD1I+TD1H with their template definitions so native types (including
	// raw bytes, int64, uint64, etc.) are preserved without JSON round-trips.
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: table,
		PostProject: []query.NamedExpr{
			{Name: "_id", Expr: query.Field("_id")},
		},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		return err
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		return err
	}

	format := normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat)
	var mat *collections.StoredDocumentJSONMaterializer
	if format == collections.DocumentFormatTemplateV1 && len(res.Rows) > 0 {
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return err
		}
		defer func() { _ = mat.Close() }()
	}

	savedIDs := make([][]byte, len(res.Rows))
	savedDocs := make([][]byte, len(res.Rows))
	for i, r := range res.Rows {
		idBytes := []byte(r.Values[0].AsString())
		rawDoc, getErr := col.GetContext(ctx, idBytes)
		if getErr != nil {
			return getErr
		}
		if mat != nil {
			if hasDefault {
				jsonDoc, mErr := mat.MaterializeJSONInto(nil, rawDoc)
				if mErr != nil {
					return mErr
				}
				dec := json.NewDecoder(bytes.NewReader(jsonDoc))
				dec.UseNumber()
				var docMap map[string]any
				if err := dec.Decode(&docMap); err == nil {
					if docMap == nil {
						docMap = make(map[string]any)
					}
					setNestedMap(docMap, colName, queryValueToGo(defaultVal))
					if enc, encErr := json.Marshal(docMap); encErr == nil {
						rawDoc = enc
					}
				}
			} else {
				rawDoc, getErr = mat.StoredDocumentTemplateV1IngestEnvelope(rawDoc)
				if getErr != nil {
					return getErr
				}
			}
		} else if hasDefault && format == collections.DocumentFormatJSON {
			dec := json.NewDecoder(bytes.NewReader(rawDoc))
			dec.UseNumber()
			var docMap map[string]any
			if dec.Decode(&docMap) == nil {
				if docMap == nil {
					docMap = make(map[string]any)
				}
				setNestedMap(docMap, colName, queryValueToGo(defaultVal))
				if enc, encErr := json.Marshal(docMap); encErr == nil {
					rawDoc = enc
				}
			}
		}
		savedIDs[i] = idBytes
		savedDocs[i] = rawDoc
	}

	extended := make([]string, len(existingDeclared)+1)
	copy(extended, existingDeclared)
	extended[len(existingDeclared)] = colName

	var tempName string
	for attempt := 0; attempt < 32; attempt++ {
		cand := fmt.Sprintf("__treedb_sql_alter_%d_%d", time.Now().UnixNano(), alterTempSeq.Add(1))
		tempMeta := meta
		tempMeta.Name = cand
		tempMeta.Options.DeclaredColumns = &extended
		_, existed, cErr := mgr.CreateCollectionWithStatus(tempMeta)
		if cErr != nil {
			return cErr
		}
		if !existed {
			tempName = cand
			break
		}
	}
	if tempName == "" {
		return fmt.Errorf("treedb/sql: failed to allocate staging collection for ALTER TABLE %q", table)
	}
	published := false
	defer func() {
		if !published {
			_, _ = mgr.DropCollection(tempName)
		}
	}()

	tempCol, err := mgr.OpenCollection(tempName)
	if err != nil {
		return err
	}
	if policy.Enabled {
		tempCol.SetRLSPolicy(policy)
	}
	if len(savedIDs) > 0 {
		const chunkSize = 1024
		for start := 0; start < len(savedIDs); start += chunkSize {
			if err := ctx.Err(); err != nil {
				return err
			}
			end := start + chunkSize
			if end > len(savedIDs) {
				end = len(savedIDs)
			}
			if format == collections.DocumentFormatTemplateV1 && hasDefault {
				var enc collections.TemplateV1Encoder
				chunkDocs := savedDocs[start:end]
				encoded := make([][]byte, len(chunkDocs))
				for i, rawJSON := range chunkDocs {
					b, encErr := enc.EncodeDocumentJSON(rawJSON)
					if encErr != nil {
						return encErr
					}
					encoded[i] = b
				}
				if _, err := tempCol.InsertBatchWithTemplateV1Encoder(savedIDs[start:end], encoded, &enc); err != nil {
					return err
				}
			} else if _, err := tempCol.InsertBatchContext(ctx, savedIDs[start:end], savedDocs[start:end]); err != nil {
				return err
			}
		}
	}
	if err := mgr.RenameCollection(tempName, table, true); err != nil {
		if errors.Is(err, collections.ErrRenameCollectionUnsupported) {
			return fmt.Errorf("%w: %v", ErrUnsupportedSQL, err)
		}
		return err
	}
	published = true
	if policy.Enabled {
		if newCol, oErr := mgr.OpenCollection(table); oErr == nil {
			newCol.SetRLSPolicy(policy)
		}
	}
	return nil
}

func queryValueToRowValue(v query.Value, typ collections.RowColumnType) (collections.RowValue, error) {
	if v.IsNullOrMissing() {
		return collections.RowNull(), nil
	}
	switch typ {
	case collections.RowColInt64:
		if v.Kind == query.KindInt64 {
			return collections.RowInt64(v.I64), nil
		}
		if v.Kind == query.KindFloat64 {
			return collections.RowInt64(int64(v.F64)), nil
		}
	case collections.RowColUint64:
		if v.Kind == query.KindUint64 {
			return collections.RowUint64(v.U64), nil
		}
		if v.Kind == query.KindInt64 && v.I64 >= 0 {
			return collections.RowUint64(uint64(v.I64)), nil
		}
	case collections.RowColFloat64:
		if f, ok := v.AsFloat64(); ok {
			return collections.RowFloat64(f), nil
		}
	case collections.RowColBool:
		if v.Kind == query.KindBool {
			return collections.RowBool(v.Bool), nil
		}
	case collections.RowColString:
		return collections.RowString(v.AsString()), nil
	case collections.RowColBytes:
		return collections.RowBytes(append([]byte(nil), v.Bytes...)), nil
	case collections.RowColJSON:
		b, err := json.Marshal(queryValueToJSONAny(v))
		if err != nil {
			return collections.RowValue{}, err
		}
		return collections.RowJSON(b), nil
	case collections.RowColFloat32Vector:
		if v.Kind == query.KindArray {
			vec := make([]float32, len(v.Elems))
			for i, e := range v.Elems {
				f, ok := e.AsFloat64()
				if !ok {
					return collections.RowValue{}, fmt.Errorf("treedb/sql: invalid vector element in row")
				}
				vec[i] = float32(f)
			}
			return collections.RowFloat32Vector(vec), nil
		}
	}
	return collections.RowNull(), nil
}

type persistedViewRecord struct {
	Name       string   `json:"name"`
	SQL        string   `json:"sql"`
	SearchPath []string `json:"search_path,omitempty"`
}

func openOrCreateViewsCollection(mgr *collections.CollectionManager) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(reservedViewsCollection)
	if err == nil {
		return col, nil
	}
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	meta := collections.CollectionMeta{
		Name: reservedViewsCollection,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}
	if _, _, err := mgr.CreateCollectionWithStatus(meta); err != nil {
		return nil, err
	}
	return mgr.OpenCollection(reservedViewsCollection)
}

func lookupView(ctx context.Context, mgr *collections.CollectionManager, name string) (string, bool, error) {
	sqlText, _, ok, err := lookupViewWithSearchPath(ctx, mgr, name)
	return sqlText, ok, err
}

func lookupViewWithSearchPath(ctx context.Context, mgr *collections.CollectionManager, name string) (string, []string, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", nil, false, err
	}
	if mgr == nil || name == "" || name == reservedViewsCollection {
		return "", nil, false, nil
	}
	col, err := mgr.OpenCollection(reservedViewsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return "", nil, false, nil
		}
		return "", nil, false, err
	}
	raw, err := col.Get([]byte(name))
	if err != nil {
		return "", nil, false, err
	}
	if len(raw) == 0 {
		return "", nil, false, nil
	}
	var rec persistedViewRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return "", nil, false, fmt.Errorf("treedb/sql: corrupt view metadata for %q: %w", name, err)
	}
	return rec.SQL, rec.SearchPath, true, nil
}

// LookupViewSelect looks up a persisted SQL view by name and returns its parsed
// SELECT statement if present.
func LookupViewSelect(ctx context.Context, mgr *collections.CollectionManager, name string) (*SelectStmt, bool, error) {
	viewSQL, viewSearchPath, ok, err := lookupViewWithSearchPath(ctx, mgr, name)
	if err != nil || !ok {
		return nil, false, err
	}
	parsed, err := Parse(viewSQL)
	if err != nil {
		return nil, false, err
	}
	sel, ok := parsed.(*SelectStmt)
	if !ok {
		return nil, false, nil
	}
	if len(viewSearchPath) > 0 {
		resolved, rerr := resolveSelectWithSearchPath(ctx, mgr, viewSearchPath, sel)
		if rerr != nil {
			return nil, false, rerr
		}
		sel = resolved
	}
	return sel, true, nil
}

// ExecCreateView executes CREATE [OR REPLACE] VIEW name AS SELECT ...
func ExecCreateView(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateViewStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil CREATE VIEW statement", ErrSyntax)
	}
	if err := collections.ValidateCollectionName(stmt.Name); err != nil {
		return err
	}
	if isReservedInternalCollection(stmt.Name) {
		return fmt.Errorf("treedb/sql: view name %q is reserved", stmt.Name)
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
	if err != nil {
		return err
	}
	defer unlock()
	existsTable, err := tableExists(mgr, stmt.Name)
	if err != nil {
		return err
	}
	if existsTable {
		return fmt.Errorf("treedb/sql: cannot create view %q: a table with the same name already exists", stmt.Name)
	}

	col, err := openOrCreateViewsCollection(mgr)
	if err != nil {
		return err
	}
	existing, err := col.Get([]byte(stmt.Name))
	if err != nil {
		return err
	}
	if len(existing) > 0 && !stmt.OrReplace {
		return fmt.Errorf("treedb/sql: view %q already exists", stmt.Name)
	}
	payload, err := json.Marshal(persistedViewRecord{
		Name:       stmt.Name,
		SQL:        stmt.QuerySQL,
		SearchPath: stmt.SearchPath,
	})
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		matched, err := col.Replace([]byte(stmt.Name), payload)
		if err != nil {
			return err
		}
		if matched {
			return nil
		}
	}
	_, err = col.InsertBatch([][]byte{[]byte(stmt.Name)}, [][]byte{payload})
	return err
}

// ExecDropView executes DROP VIEW [IF EXISTS] name.
func ExecDropView(ctx context.Context, mgr *collections.CollectionManager, stmt *DropViewStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil DROP VIEW statement", ErrSyntax)
	}
	col, err := mgr.OpenCollection(reservedViewsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if stmt.IfExists {
				return nil
			}
			return fmt.Errorf("treedb/sql: view %q does not exist", stmt.Name)
		}
		return err
	}
	deleted, err := col.DeleteDocument([]byte(stmt.Name))
	if err != nil {
		return err
	}
	if !deleted && !stmt.IfExists {
		return fmt.Errorf("treedb/sql: view %q does not exist", stmt.Name)
	}
	return nil
}

func rebuildVectorIndexWithRetry(ctx context.Context, col *collections.Collection, indexName string) error {
	const maxRebuildAttempts = 3
	var rberr error
	for attempt := 0; attempt < maxRebuildAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := col.Flush(); err != nil {
			return err
		}
		_, rberr = col.RebuildVectorIndex(indexName)
		if rberr == nil {
			return nil
		}
		if !strings.Contains(rberr.Error(), "diff=manifest_progress") &&
			!errors.Is(rberr, collections.ErrConcurrentMutation) {
			return rberr
		}
	}
	return rberr
}

// ExecReindex executes REINDEX TABLE name or REINDEX INDEX name ON table.
// It flushes buffered writes/typed columns and rebuilds matching vector indexes
// (reclaiming stale column asset segments after rebuild).
func ExecReindex(ctx context.Context, mgr *collections.CollectionManager, stmt *ReindexStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil {
		return fmt.Errorf("%w: nil REINDEX statement", ErrSyntax)
	}
	if err := collections.ValidateCollectionName(stmt.Table); err != nil {
		return err
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: table name %q is reserved", stmt.Table)
	}
	kind := strings.ToUpper(strings.TrimSpace(stmt.Kind))
	if kind != "TABLE" && kind != "INDEX" {
		return fmt.Errorf("%w: unsupported REINDEX kind %q", ErrUnsupportedSQL, stmt.Kind)
	}
	if kind == "INDEX" && strings.TrimSpace(stmt.Name) == "" {
		return fmt.Errorf("%w: REINDEX INDEX requires an index name", ErrSyntax)
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return err
	}
	meta := col.Meta()

	if kind == "TABLE" {
		if err := col.Flush(); err != nil {
			return err
		}
		for _, vi := range meta.VectorIndexes {
			if err := rebuildVectorIndexWithRetry(ctx, col, vi.Name); err != nil {
				return fmt.Errorf("treedb/sql: REINDEX TABLE %q vector index %q: %w", stmt.Table, vi.Name, err)
			}
		}
		if len(meta.VectorIndexes) > 0 {
			_ = col.AdvanceColumnAssetDurableFallback(ctx)
			_, _ = col.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{})
		}
		return nil
	}

	// kind == "INDEX"
	for _, vi := range meta.VectorIndexes {
		if vi.Name == stmt.Name {
			if err := rebuildVectorIndexWithRetry(ctx, col, vi.Name); err != nil {
				return fmt.Errorf("treedb/sql: REINDEX INDEX %q ON %q: %w", stmt.Name, stmt.Table, err)
			}
			_ = col.AdvanceColumnAssetDurableFallback(ctx)
			_, _ = col.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{})
			return nil
		}
	}
	for _, idx := range meta.Indexes {
		if idx.Name == stmt.Name {
			return col.Flush()
		}
	}
	for _, ti := range meta.TextIndexes {
		if ti.Name == stmt.Name {
			return col.Flush()
		}
	}
	return fmt.Errorf("treedb/sql: index %q does not exist on table %q", stmt.Name, stmt.Table)
}

// alterColPlan tracks, per output column, where its value comes from while
// ALTER TABLE actions are applied in order.
type alterColPlan struct {
	def      collections.RowColumnDef
	src      int  // index into the original columns
	retyped  bool // value must be converted from the original type
	usingIdx int  // index into USING expressions, or -1
}

func alterFindColumn(plan []alterColPlan, name string) int {
	for i, c := range plan {
		if c.def.Name == name {
			return i
		}
	}
	for i, c := range plan {
		if strings.EqualFold(c.def.Name, name) {
			return i
		}
	}
	return -1
}

// ExecAlterTable executes comma-separated ALTER TABLE ... DROP COLUMN and
// ALTER COLUMN actions atomically by rebuilding the table via a staging collection.
func ExecAlterTable(ctx context.Context, mgr *collections.CollectionManager, stmt *AlterTableStmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil {
		return errors.New("treedb/sql: nil CollectionManager")
	}
	if stmt == nil || len(stmt.Actions) == 0 {
		return fmt.Errorf("%w: empty ALTER TABLE statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return fmt.Errorf("treedb/sql: cannot alter reserved collection %q", stmt.Table)
	}
	if isPartitionAlterStmt(stmt) {
		return execAlterTablePartition(ctx, mgr, stmt)
	}
	if err := rejectAlterOnPartitionedTable(mgr, stmt.Table); err != nil {
		return err
	}
	unlockBarrier, err := acquireTableWriteLock(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		return err
	}
	defer unlockBarrier()
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return err
	}
	defer unlock()

	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return err
	}
	meta := col.Meta()
	engine := collections.InferCollectionEngine(meta)
	if meta.Options.ColumnSidecars != nil || len(meta.VectorIndexes) > 0 || engine == collections.EngineColumn || engine == collections.EngineVector {
		return fmt.Errorf("%w: ALTER TABLE is not supported on typed column tables or tables with column sidecars or vector indexes", ErrUnsupportedSQL)
	}
	if meta.Options.RowSchema == nil {
		return fmt.Errorf("%w: ALTER TABLE DROP/ALTER COLUMN requires a strict row schema (ENGINE = row or hybrid)", ErrUnsupportedSQL)
	}
	policy := col.RLSPolicy()
	if policy.Enabled {
		p, ok := collections.PrincipalFromContext(ctx)
		if !ok {
			return collections.ErrRLSMissingPrincipal
		}
		if !p.AllowBypass {
			return fmt.Errorf("%w: ALTER TABLE on RLS-enabled table %q requires an AllowBypass principal", collections.ErrRLSDenied, stmt.Table)
		}
	}

	oldCols := meta.Options.RowSchema.Columns
	plan := make([]alterColPlan, len(oldCols))
	for i, c := range oldCols {
		plan[i] = alterColPlan{def: c, src: i, usingIdx: -1}
	}
	newChecks := slices.Clone(meta.Options.RowSchema.CheckConstraints)
	newFKs := slices.Clone(meta.Options.RowSchema.ForeignKeys)
	var addedChecks []collections.RowCheckConstraint
	var addedFKs []collections.RowForeignKeyConstraint
	var usings []Expr
	dropIdx := map[string]bool{}
	var droppedSerial []string
	var droppedUserTypeCols []string
	retypedUserTypes := map[string]string{}
	targetEnumByCol := map[string]*persistedUserType{}
	for _, act := range stmt.Actions {
		switch act.Kind {
		case AlterActionAddCheck:
			colByName := make(map[string]int, len(plan))
			for pi, p := range plan {
				colByName[p.def.Name] = pi
			}
			cc := act.Check
			expr := cc.Expr
			if expr == nil {
				var err error
				expr, err = parseCheckExprCached(cc.ExprSQL)
				if err != nil {
					return err
				}
			}
			if err := validateCheckExprAST(stmt.Table, colByName, expr); err != nil {
				return err
			}
			usedNames := make(map[string]struct{}, len(newChecks)+len(newFKs))
			for _, existing := range newChecks {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			for _, existing := range newFKs {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			cname := cc.Name
			if cname != "" {
				if _, dup := usedNames[cname]; dup {
					return fmt.Errorf("treedb/sql: duplicate constraint name %q on table %q", cname, stmt.Table)
				}
			} else {
				cname = allocateConstraintName(usedNames, fmt.Sprintf("%s_check", stmt.Table))
			}
			rc := collections.RowCheckConstraint{Name: cname, Expr: cc.ExprSQL}
			newChecks = append(newChecks, rc)
			addedChecks = append(addedChecks, rc)
			continue
		case AlterActionAddForeignKey:
			colByName := make(map[string]int, len(plan))
			curCols := make([]collections.RowColumnDef, len(plan))
			for pi, p := range plan {
				colByName[p.def.Name] = pi
				curCols[pi] = p.def
			}
			usedNames := make(map[string]struct{}, len(newChecks)+len(newFKs))
			for _, existing := range newChecks {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			for _, existing := range newFKs {
				if existing.Name != "" {
					usedNames[existing.Name] = struct{}{}
				}
			}
			selfSchema := &collections.RowSchema{Columns: curCols, OrderedPrimaryKeyIDs: meta.Options.RowSchema.OrderedPrimaryKeyIDs}
			rfk, err := resolveForeignKeyDef(mgr, nil, stmt.Table, selfSchema, colByName, usedNames, *act.ForeignKey)
			if err != nil {
				return err
			}
			newFKs = append(newFKs, rfk)
			addedFKs = append(addedFKs, rfk)
			continue
		case AlterActionDropConstraint:
			found := false
			for ci, existing := range newChecks {
				if existing.Name == act.ConstraintName {
					newChecks = append(newChecks[:ci], newChecks[ci+1:]...)
					found = true
					break
				}
			}
			if !found {
				for fi, existing := range newFKs {
					if existing.Name == act.ConstraintName {
						newFKs = append(newFKs[:fi], newFKs[fi+1:]...)
						found = true
						break
					}
				}
			}
			if !found && !act.IfExists {
				return fmt.Errorf("treedb/sql: constraint %q of table %q does not exist", act.ConstraintName, stmt.Table)
			}
			continue
		}
		i := alterFindColumn(plan, act.Column)
		if i < 0 {
			if act.Kind == AlterActionDropColumn && act.IfExists {
				continue
			}
			return fmt.Errorf("treedb/sql: column %q of table %q does not exist", act.Column, stmt.Table)
		}
		c := &plan[i]
		switch act.Kind {
		case AlterActionDropColumn:
			if c.def.PrimaryKey || c.def.Name == "_id" {
				return fmt.Errorf("%w: cannot drop primary key column %q", ErrUnsupportedSQL, c.def.Name)
			}
			if err := checkAlterDropColumnGeneratedDeps(stmt.Table, plan, c.def.Name); err != nil {
				return err
			}
			if err := checkColumnNotReferencedByIncomingFKInTx(mgr, nil, stmt.Table, c.def.Name); err != nil {
				return err
			}
			if tix := alterTextIndexOnColumn(meta, c.def.Name); tix != "" {
				return fmt.Errorf("%w: cannot drop column %q used by text index %q", ErrUnsupportedSQL, c.def.Name, tix)
			}
			for _, ix := range alterIndexesOnColumn(meta, c.def.Name) {
				if !act.Cascade {
					return fmt.Errorf("treedb/sql: cannot drop column %q because index %q depends on it (use CASCADE)", c.def.Name, ix)
				}
				dropIdx[ix] = true
			}
			if c.def.AutoIncrement {
				droppedSerial = append(droppedSerial, c.def.Name)
			}
			droppedUserTypeCols = append(droppedUserTypeCols, c.def.Name)
			delete(retypedUserTypes, c.def.Name)
			delete(targetEnumByCol, c.def.Name)
			plan = append(plan[:i], plan[i+1:]...)
		case AlterActionSetDefault:
			if c.def.GeneratedExpr != "" {
				return errGeneratedAlterDefault(c.def.Name)
			}
			return fmt.Errorf("%w: ALTER COLUMN SET DEFAULT is not supported (column defaults are not persisted)", ErrUnsupportedSQL)
		case AlterActionDropDefault:
			if c.def.GeneratedExpr != "" {
				return errGeneratedAlterDefault(c.def.Name)
			}
			// Columns never carry a persisted default, so this is a valid no-op.
		case AlterActionSetNotNull:
			c.def.Nullable = false
		case AlterActionDropNotNull:
			if c.def.PrimaryKey {
				return fmt.Errorf("treedb/sql: cannot drop NOT NULL on primary key column %q", c.def.Name)
			}
			c.def.Nullable = true
		case AlterActionSetType:
			if err := checkAlterColumnTypeGeneratedDeps(stmt.Table, plan, c.def.Name); err != nil {
				return err
			}
			if c.def.PrimaryKey || c.def.Name == "_id" {
				return fmt.Errorf("%w: cannot change the type of primary key column %q", ErrUnsupportedSQL, c.def.Name)
			}
			if tix := alterTextIndexOnColumn(meta, c.def.Name); tix != "" {
				return fmt.Errorf("%w: cannot change type of column %q used by text index %q", ErrUnsupportedSQL, c.def.Name, tix)
			}
			if c.retyped {
				return fmt.Errorf("%w: column %q type changed more than once in one ALTER TABLE", ErrUnsupportedSQL, c.def.Name)
			}
			if len(alterIndexesOnColumn(meta, c.def.Name)) > 0 {
				return fmt.Errorf("%w: cannot change type of indexed column %q (drop the index first)", ErrUnsupportedSQL, c.def.Name)
			}
			colDef := ColumnDef{Name: c.def.Name, TypeName: act.TypeName, VectorDims: act.VectorDims}
			mc, mErr := mapSQLColumnTypeWithMgr(mgr, colDef)
			if mErr != nil {
				return mErr
			}
			targetUT, isUserType, uErr := lookupUserTypeForColumnDef(mgr, colDef)
			if uErr != nil {
				return uErr
			}
			if isUserType {
				retypedUserTypes[c.def.Name] = targetUT.Name
				if targetUT.Kind == UserTypeEnum || targetUT.Kind == UserTypeDomain {
					targetEnumByCol[c.def.Name] = targetUT
				} else {
					delete(targetEnumByCol, c.def.Name)
				}
			} else {
				retypedUserTypes[c.def.Name] = ""
				delete(targetEnumByCol, c.def.Name)
			}
			if mc.isVector || c.def.Type == collections.RowColFloat32Vector {
				return fmt.Errorf("%w: ALTER COLUMN TYPE involving vector columns is not supported", ErrUnsupportedSQL)
			}
			if mc.arrayElemType != "" || c.def.ArrayElementType != "" {
				return fmt.Errorf("%w: ALTER COLUMN TYPE involving array columns is not supported", ErrUnsupportedSQL)
			}
			if c.def.AutoIncrement && mc.rowType != collections.RowColInt64 {
				return fmt.Errorf("%w: SERIAL column %q can only change to an integer type", ErrUnsupportedSQL, c.def.Name)
			}
			if act.Using == nil && mc.rowType != c.def.Type && !alterCanImplicitCast(c.def.Type, mc.rowType) {
				return fmt.Errorf("treedb/sql: column %q cannot be cast to type %s automatically; specify USING", c.def.Name, act.TypeName)
			}
			if mc.rowType != c.def.Type || act.Using != nil {
				c.retyped = true
				c.def.Type = mc.rowType
				if act.Using != nil {
					c.usingIdx = len(usings)
					usings = append(usings, act.Using)
				}
			}
		}
	}
	origTypes := make(map[string]collections.RowColumnType, len(oldCols))
	for _, c := range oldCols {
		origTypes[c.Name] = c.Type
	}
	for _, u := range usings {
		if err := alterValidateUsing(u, stmt.Table, origTypes); err != nil {
			return err
		}
		if exprNeedsExtended(u) || containsAggregate(u) {
			return fmt.Errorf("%w: ALTER COLUMN TYPE USING supports only scalar expressions over the table's columns", ErrUnsupportedSQL)
		}
	}
	if len(plan) == 0 {
		return fmt.Errorf("treedb/sql: cannot drop all columns of table %q", stmt.Table)
	}

	newCols := make([]collections.RowColumnDef, len(plan))
	newColByName := make(map[string]int, len(plan))
	hasRetyped := false
	for i, c := range plan {
		newCols[i] = c.def
		newColByName[c.def.Name] = i
		if c.retyped {
			hasRetyped = true
		}
	}
	for _, cc := range newChecks {
		expr, err := parseCheckExprCached(cc.Expr)
		if err != nil {
			return err
		}
		if err := validateCheckExprAST(stmt.Table, newColByName, expr); err != nil {
			return err
		}
	}
	newSchema := &collections.RowSchema{
		Columns:              newCols,
		OrderedPrimaryKeyIDs: meta.Options.RowSchema.OrderedPrimaryKeyIDs,
		CheckConstraints:     newChecks,
		ForeignKeys:          newFKs,
	}
	if err := collections.ValidateRowSchema(newSchema); err != nil {
		return err
	}

	ids, rows, err := alterReadRows(ctx, mgr, col, stmt.Table, oldCols, usings)
	if err != nil {
		return err
	}
	newRows := make([][]collections.RowValue, len(rows))
	for r, vals := range rows {
		out := make([]collections.RowValue, len(plan))
		for j, c := range plan {
			v := vals[1+c.src]
			var rv collections.RowValue
			var cErr error
			switch {
			case c.usingIdx >= 0:
				rv, cErr = alterStrictRowValue(vals[1+len(oldCols)+c.usingIdx], c.def.Type)
			case c.retyped:
				rv, cErr = alterImplicitCast(v, c.def.Type)
			default:
				rv, cErr = queryValueToRowValueForCol(v, c.def)
			}
			if cErr != nil {
				return fmt.Errorf("treedb/sql: column %q: %w", c.def.Name, cErr)
			}
			if rv.IsNull && !c.def.Nullable {
				return fmt.Errorf("treedb/sql: column %q of table %q contains null values", c.def.Name, stmt.Table)
			}
			if ut, ok := targetEnumByCol[c.def.Name]; ok {
				if ut.Kind == UserTypeDomain {
					var dErr error
					rv, dErr = coerceRowValueForDomain(ut, c.def, rv)
					if dErr != nil {
						return dErr
					}
				} else if err := validateRowValueForEnum(ut, rv); err != nil {
					return err
				}
			}
			out[j] = rv
		}
		newRows[r] = out
	}

	checksToValidate := addedChecks
	if hasRetyped {
		checksToValidate = newChecks
	}
	if len(checksToValidate) > 0 {
		checkSchema := &collections.RowSchema{Columns: newCols, CheckConstraints: checksToValidate}
		for _, rv := range newRows {
			if err := validateCheckConstraintsOnRowValues(stmt.Table, checkSchema, rv); err != nil {
				return err
			}
		}
	}
	if len(addedFKs) > 0 {
		// Validate existing rows against each newly added FOREIGN KEY constraint.
		for _, fk := range addedFKs {
			refCol, rErr := mgr.OpenCollection(fk.RefTable)
			if rErr != nil {
				return fmt.Errorf("treedb/sql: referenced table %q does not exist", fk.RefTable)
			}
			refMeta := refCol.Meta()
			refSchema := refMeta.Options.RowSchema
			if refSchema == nil {
				return fmt.Errorf("treedb/sql: referenced table %q does not have a row schema", fk.RefTable)
			}
			// Load referenced tuples.
			var refTuples [][]query.Value
			if fk.RefTable == stmt.Table {
				for _, rv := range newRows {
					refTuples = append(refTuples, rowValuesToQueryTuple(newSchema, rv))
				}
			} else {
				postProj := make([]query.NamedExpr, len(refSchema.Columns))
				for ci, rc := range refSchema.Columns {
					postProj[ci] = query.NamedExpr{Name: rc.Name, Expr: query.Field(rc.Name)}
				}
				cp, cpErr := query.Compile(refCol, mgr, query.QueryPlan{
					CollectionName: fk.RefTable,
					PostProject:    postProj,
				}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
				if cpErr != nil {
					return cpErr
				}
				res, resErr := cp.Execute(ctx)
				if resErr != nil {
					return resErr
				}
				for _, r := range res.Rows {
					refTuples = append(refTuples, r.Values)
				}
			}
			for _, rv := range newRows {
				tuple := rowValuesToQueryTuple(newSchema, rv)
				vals, hasNull := extractColsFromTuple(newSchema, tuple, fk.Columns)
				if hasNull {
					continue
				}
				matched := false
				for _, rt := range refTuples {
					rVals, rNull := extractColsFromTuple(refSchema, rt, fk.RefColumns)
					if !rNull && tuplesMatchOnCols(rVals, vals) {
						matched = true
						break
					}
				}
				if !matched {
					return fmt.Errorf("%w %q on table %q: key is not present in table %q", ErrForeignKeyViolation, fk.Name, stmt.Table, fk.RefTable)
				}
			}
		}
	}

	tempMeta := meta
	tempMeta.Options.RowSchema = newSchema
	if meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0 {
		declared := make([]string, 0, len(newCols))
		for _, c := range newCols {
			declared = append(declared, c.Name)
		}
		tempMeta.Options.DeclaredColumns = &declared
	}
	tempMeta.Indexes = nil
	for _, ix := range meta.Indexes {
		if !dropIdx[ix.Name] {
			tempMeta.Indexes = append(tempMeta.Indexes, ix)
		}
	}
	if err := alterSwapRowTable(ctx, mgr, stmt.Table, tempMeta, policy, ids, newRows); err != nil {
		return err
	}
	for _, name := range droppedSerial {
		initColumnSerialSequence(mgr, stmt.Table, name, 0)
	}
	if err := updateTableColumnUserTypesAfterAlter(ctx, mgr, stmt.Table, droppedUserTypeCols, retypedUserTypes); err != nil {
		return err
	}
	return nil
}

// alterFieldMatches reports whether an index field is the column or a dotted subpath of it.
func alterFieldMatches(field, name string) bool {
	return field == name || strings.HasPrefix(field, name+".")
}

func alterTextIndexOnColumn(meta collections.CollectionMeta, name string) string {
	for _, tix := range meta.TextIndexes {
		for _, f := range tix.Fields {
			if alterFieldMatches(f.Field, name) {
				return tix.Name
			}
		}
	}
	return ""
}

func alterIndexesOnColumn(meta collections.CollectionMeta, name string) []string {
	var out []string
	for _, ix := range meta.Indexes {
		hit := alterFieldMatches(ix.Field, name)
		for _, comp := range ix.Components {
			hit = hit || alterFieldMatches(comp.Field, name)
		}
		if hit {
			out = append(out, ix.Name)
		}
	}
	return out
}

// alterReadRows returns each row as [_id, original columns..., USING results...].
func alterReadRows(ctx context.Context, mgr *collections.CollectionManager, col *collections.Collection, table string, oldCols []collections.RowColumnDef, usings []Expr) ([][]byte, [][]query.Value, error) {
	var rows [][]query.Value
	if len(usings) == 0 {
		proj := []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}}
		for _, c := range oldCols {
			proj = append(proj, query.NamedExpr{Name: c.Name, Expr: query.Field(c.Name)})
		}
		cp, err := query.Compile(col, mgr, query.QueryPlan{CollectionName: table, PostProject: proj}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			return nil, nil, err
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			return nil, nil, err
		}
		for _, r := range res.Rows {
			rows = append(rows, r.Values)
		}
	} else {
		items := []SelectItem{{Expr: &IdentExpr{Parts: []string{"_id"}}}}
		for _, c := range oldCols {
			items = append(items, SelectItem{Expr: &IdentExpr{Parts: []string{c.Name}}})
		}
		for _, u := range usings {
			items = append(items, SelectItem{Expr: u})
		}
		sel := &SelectStmt{Select: items, From: TableRef{Name: table}}
		_, got, err := materializeSelectWithCols(ctx, mgr, sel, nil, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			return nil, nil, err
		}
		rows = got
	}
	ids := make([][]byte, len(rows))
	for i, r := range rows {
		ids[i] = []byte(r[0].AsString())
	}
	return ids, rows, nil
}

// alterStrictRowValue converts a USING result to typ without the silent
// coercions of queryValueToRowValue: mismatched kinds and out-of-range values are errors.
func alterStrictRowValue(v query.Value, typ collections.RowColumnType) (collections.RowValue, error) {
	if v.IsNullOrMissing() {
		return collections.RowNull(), nil
	}
	bad := func() (collections.RowValue, error) {
		return collections.RowNull(), fmt.Errorf("USING expression result cannot be converted to %s", typ)
	}
	switch typ {
	case collections.RowColString:
		if v.Kind == query.KindString {
			return collections.RowString(v.AsString()), nil
		}
	case collections.RowColBytes:
		if v.Kind == query.KindBytes {
			return collections.RowBytes(append([]byte(nil), v.Bytes...)), nil
		}
	case collections.RowColJSON:
		if v.Kind == query.KindString || v.Kind == query.KindBytes {
			raw := bytes.TrimSpace([]byte(v.AsString()))
			if v.Kind == query.KindBytes {
				raw = bytes.TrimSpace(v.Bytes)
			}
			if !json.Valid(raw) {
				return collections.RowNull(), errors.New("USING expression result is not valid JSON")
			}
			return collections.RowJSON(append([]byte(nil), raw...)), nil
		}
		return queryValueToRowValue(v, typ)
	case collections.RowColInt64:
		switch v.Kind {
		case query.KindInt64:
			return collections.RowInt64(v.I64), nil
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 {
				return collections.RowInt64(int64(v.U64)), nil
			}
		case query.KindFloat64:
			if !math.IsNaN(v.F64) && v.F64 >= -9223372036854775808.0 && v.F64 < 9223372036854775808.0 {
				return collections.RowInt64(int64(v.F64)), nil
			}
		}
	case collections.RowColUint64:
		switch v.Kind {
		case query.KindUint64:
			return collections.RowUint64(v.U64), nil
		case query.KindInt64:
			if v.I64 >= 0 {
				return collections.RowUint64(uint64(v.I64)), nil
			}
		}
	case collections.RowColFloat64:
		if v.Kind == query.KindFloat64 || v.Kind == query.KindInt64 || v.Kind == query.KindUint64 {
			f, _ := v.AsFloat64()
			return collections.RowFloat64(f), nil
		}
	case collections.RowColBool:
		if v.Kind == query.KindBool {
			return collections.RowBool(v.Bool), nil
		}
	}
	return bad()
}

func alterIsNumericType(t collections.RowColumnType) bool {
	return t == collections.RowColInt64 || t == collections.RowColUint64 || t == collections.RowColFloat64
}

// alterCanImplicitCast reports whether ALTER COLUMN TYPE may convert from -> to without USING.
func alterCanImplicitCast(from, to collections.RowColumnType) bool {
	if to == collections.RowColString {
		return alterIsNumericType(from) || from == collections.RowColBool
	}
	return alterIsNumericType(from) && alterIsNumericType(to)
}

// alterImplicitCast converts v to type to for casts accepted by alterCanImplicitCast.
func alterImplicitCast(v query.Value, to collections.RowColumnType) (collections.RowValue, error) {
	if v.IsNullOrMissing() {
		return collections.RowNull(), nil
	}
	if to == collections.RowColString {
		switch v.Kind {
		case query.KindInt64:
			return collections.RowString(strconv.FormatInt(v.I64, 10)), nil
		case query.KindUint64:
			return collections.RowString(strconv.FormatUint(v.U64, 10)), nil
		case query.KindFloat64:
			return collections.RowString(strconv.FormatFloat(v.F64, 'g', -1, 64)), nil
		case query.KindBool:
			return collections.RowString(strconv.FormatBool(v.Bool)), nil
		}
		return collections.RowNull(), fmt.Errorf("unexpected value kind for text cast; specify USING")
	}
	var f float64
	var i int64
	isInt := true
	switch v.Kind {
	case query.KindInt64:
		i, f = v.I64, float64(v.I64)
	case query.KindUint64:
		f = float64(v.U64)
		if v.U64 > math.MaxInt64 {
			isInt = false
		} else {
			i = int64(v.U64)
		}
	case query.KindFloat64:
		f, isInt = v.F64, false
	default:
		return collections.RowNull(), fmt.Errorf("unexpected value kind for numeric cast; specify USING")
	}
	switch to {
	case collections.RowColFloat64:
		return collections.RowFloat64(f), nil
	case collections.RowColInt64:
		if !isInt {
			if math.IsNaN(f) || f < -9.2e18 || f > 9.2e18 {
				return collections.RowNull(), fmt.Errorf("value %v out of range for bigint", f)
			}
			i = int64(math.Round(f))
		}
		return collections.RowInt64(i), nil
	case collections.RowColUint64:
		switch {
		case v.Kind == query.KindUint64:
			return collections.RowUint64(v.U64), nil
		case isInt && i >= 0:
			return collections.RowUint64(uint64(i)), nil
		case !isInt && !math.IsNaN(f) && f >= 0 && f < 1.8e19:
			return collections.RowUint64(uint64(math.Round(f))), nil
		}
		return collections.RowNull(), fmt.Errorf("negative or out-of-range value for unsigned type")
	}
	return collections.RowNull(), fmt.Errorf("cannot be cast to %s automatically; specify USING", to)
}

// alterSwapRowTable stages rows into a temporary collection with tempMeta and
// atomically renames it over table.
func alterSwapRowTable(ctx context.Context, mgr *collections.CollectionManager, table string, tempMeta collections.CollectionMeta, policy collections.RLSPolicy, ids [][]byte, rows [][]collections.RowValue) error {
	var tempName string
	for attempt := 0; attempt < 32; attempt++ {
		cand := fmt.Sprintf("__treedb_sql_alter_%d_%d", time.Now().UnixNano(), alterTempSeq.Add(1))
		tempMeta.Name = cand
		_, existed, cErr := mgr.CreateCollectionWithStatus(tempMeta)
		if cErr != nil {
			return cErr
		}
		if !existed {
			tempName = cand
			break
		}
	}
	if tempName == "" {
		return fmt.Errorf("treedb/sql: failed to allocate staging collection for ALTER TABLE %q", table)
	}
	published := false
	defer func() {
		if !published {
			_, _ = mgr.DropCollection(tempName)
		}
	}()
	tempCol, err := mgr.OpenCollection(tempName)
	if err != nil {
		return err
	}
	if policy.Enabled {
		tempCol.SetRLSPolicy(policy)
	}
	const chunkSize = 1024
	for start := 0; start < len(ids); start += chunkSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(start+chunkSize, len(ids))
		if _, err := tempCol.InsertRowBatchContext(ctx, ids[start:end], rows[start:end]); err != nil {
			return err
		}
	}
	if err := mgr.RenameCollection(tempName, table, true); err != nil {
		if errors.Is(err, collections.ErrRenameCollectionUnsupported) {
			return fmt.Errorf("%w: %v", ErrUnsupportedSQL, err)
		}
		return err
	}
	published = true
	if policy.Enabled {
		if newCol, oErr := mgr.OpenCollection(table); oErr == nil {
			newCol.SetRLSPolicy(policy)
		}
	}
	return nil
}

// alterValidateUsing rejects USING expressions referencing unknown columns
// (the SELECT lowering would otherwise silently evaluate them to NULL).
func alterValidateUsing(e Expr, table string, cols map[string]collections.RowColumnType) error {
	var walk func(Expr) error
	walkAll := func(es ...Expr) error {
		for _, x := range es {
			if err := walk(x); err != nil {
				return err
			}
		}
		return nil
	}
	walk = func(e Expr) error {
		switch n := e.(type) {
		case nil, *LiteralExpr, *ParamExpr:
			return nil
		case *IdentExpr:
			parts := n.Parts
			if len(parts) >= 3 && strings.EqualFold(parts[0], "public") && parts[1] == table {
				parts = parts[2:]
			} else if len(parts) >= 2 && parts[0] == table {
				parts = parts[1:]
			}
			if len(parts) == 0 {
				return fmt.Errorf("treedb/sql: invalid column reference in USING expression")
			}
			if parts[0] == "_id" && len(parts) == 1 {
				return nil
			}
			typ, ok := cols[parts[0]]
			if !ok {
				return fmt.Errorf("treedb/sql: column %q referenced in USING expression does not exist", strings.Join(n.Parts, "."))
			}
			if len(parts) > 1 && typ != collections.RowColJSON {
				return fmt.Errorf("treedb/sql: cannot access subpath of non-JSON column %q in USING expression", parts[0])
			}
			return nil
		case *BinaryExpr:
			return walkAll(n.Left, n.Right)
		case *UnaryExpr:
			return walk(n.Child)
		case *InExpr:
			return walkAll(append([]Expr{n.Child}, n.List...)...)
		case *BetweenExpr:
			return walkAll(n.Child, n.Low, n.High)
		case *LikeExpr:
			return walkAll(n.Child, n.Pattern)
		case *JSONPathExpr:
			return walk(n.Target)
		case *FuncExpr:
			return walkAll(n.Args...)
		case *CastExpr:
			return walk(n.Expr)
		case *ArrayExpr:
			return walkAll(n.Elements...)
		case *SubscriptExpr:
			return walkAll(n.Target, n.Index)
		case *CaseExpr:
			if err := walkAll(n.Operand, n.Else); err != nil {
				return err
			}
			for _, w := range n.Whens {
				if err := walkAll(w.Cond, w.Result); err != nil {
					return err
				}
			}
			return nil
		}
		return fmt.Errorf("%w: ALTER COLUMN TYPE USING supports only scalar expressions over the table's columns", ErrUnsupportedSQL)
	}
	return walk(e)
}

func stageCreateIndexOnMeta(meta collections.CollectionMeta, stmt *CreateIndexStmt) (collections.CollectionMeta, bool, error) {
	if stmt == nil {
		return meta, false, fmt.Errorf("%w: nil CREATE INDEX statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return meta, false, fmt.Errorf("treedb/sql: cannot create index on reserved collection %q", stmt.Table)
	}
	switch stmt.Kind {
	case IndexKindBTree:
		var (
			valueType  collections.IndexValueType
			hasValType bool
			sparse     bool
			multiKey   bool
			ttlSecs    *int64
		)
		for _, opt := range stmt.Options {
			if opt.IsList {
				return meta, false, fmt.Errorf("treedb/sql: CREATE INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "value_type":
				switch strings.ToLower(strings.TrimSpace(opt.Value)) {
				case "string":
					valueType = collections.IndexValueString
				case "bool":
					valueType = collections.IndexValueBool
				case "int64":
					valueType = collections.IndexValueInt64
				case "double":
					valueType = collections.IndexValueDouble
				case "bson-ordered-v2", "bson_ordered_v2":
					valueType = collections.IndexValueBSONOrderedV2
				default:
					return meta, false, fmt.Errorf("treedb/sql: unsupported index value_type %q", opt.Value)
				}
				hasValType = true
			case "sparse":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				sparse = v
			case "multi_key":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				multiKey = v
			case "expire_after_seconds":
				v, err := parseDDLNonNegativeInt64(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				ttlSecs = &v
			default:
				return meta, false, fmt.Errorf("treedb/sql: unsupported CREATE INDEX option %q", opt.Key)
			}
		}
		components := make([]collections.IndexComponent, len(stmt.Columns))
		for i, c := range stmt.Columns {
			dir := collections.IndexDirectionAscending
			if c.Desc {
				dir = collections.IndexDirectionDescending
			}
			components[i] = collections.IndexComponent{
				Field:     c.Column,
				Direction: dir,
			}
		}
		if !hasValType {
			valueType = collections.IndexValueBSONOrderedV2
			if len(components) == 1 && components[0].Direction == collections.IndexDirectionAscending && meta.Options.RowSchema != nil {
				for _, rc := range meta.Options.RowSchema.Columns {
					if rc.Name == components[0].Field {
						switch rc.Type {
						case collections.RowColInt64:
							valueType = collections.IndexValueInt64
						case collections.RowColFloat64:
							valueType = collections.IndexValueDouble
						case collections.RowColBool:
							valueType = collections.IndexValueBool
						case collections.RowColString:
							valueType = collections.IndexValueString
						}
						break
					}
				}
			}
		}
		def := collections.IndexDefinition{
			Name:               stmt.Name,
			Field:              components[0].Field,
			ValueType:          valueType,
			Unique:             stmt.Unique,
			MultiKey:           multiKey,
			Sparse:             sparse,
			ExpireAfterSeconds: ttlSecs,
		}
		if valueType == collections.IndexValueBSONOrderedV2 || len(components) > 1 || components[0].Direction == collections.IndexDirectionDescending {
			def.Components = components
		}
		for _, existing := range meta.Indexes {
			if existing.Name == stmt.Name {
				if stmt.IfNotExists {
					return meta, true, nil
				}
				return meta, false, fmt.Errorf("treedb/sql: index %q already exists on table %q", stmt.Name, stmt.Table)
			}
		}
		meta.Indexes = append(append([]collections.IndexDefinition(nil), meta.Indexes...), def)
		return meta, false, nil

	case IndexKindText:
		if stmt.Unique {
			return meta, false, fmt.Errorf("%w: TEXT index cannot be UNIQUE", ErrSyntax)
		}
		fields := make([]collections.TextIndexField, len(stmt.Columns))
		for i, c := range stmt.Columns {
			if c.Desc {
				return meta, false, fmt.Errorf("%w: TEXT index column %q cannot specify DESC", ErrSyntax, c.Column)
			}
			fields[i] = collections.TextIndexField{Field: c.Column, Weight: 1.0}
		}
		def := collections.TextIndexDefinition{
			Name:   stmt.Name,
			Fields: fields,
		}
		for _, opt := range stmt.Options {
			if opt.IsList {
				return meta, false, fmt.Errorf("treedb/sql: CREATE TEXT INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "analyzer":
				def.Analyzer = collections.TextAnalyzer(strings.ToLower(strings.TrimSpace(opt.Value)))
			case "store_positions":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.StorePositions = v
			case "store_offsets":
				v, err := parseDDLBool(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.StoreOffsets = v
			case "max_token_bytes":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				if def.AnalyzerOptions == nil {
					def.AnalyzerOptions = &collections.TextAnalyzerOptions{}
				}
				def.AnalyzerOptions.MaxTokenBytes = n
			case "version":
				def.Version = collections.TextIndexVersion(strings.ToLower(strings.TrimSpace(opt.Value)))
			default:
				return meta, false, fmt.Errorf("treedb/sql: unsupported CREATE TEXT INDEX option %q", opt.Key)
			}
		}
		for _, existing := range meta.TextIndexes {
			if existing.Name == stmt.Name {
				if stmt.IfNotExists {
					return meta, true, nil
				}
				return meta, false, fmt.Errorf("treedb/sql: text index %q already exists on table %q", stmt.Name, stmt.Table)
			}
		}
		meta.TextIndexes = append(append([]collections.TextIndexDefinition(nil), meta.TextIndexes...), def)
		return meta, false, nil

	case IndexKindVector:
		if stmt.Unique {
			return meta, false, fmt.Errorf("%w: VECTOR index cannot be UNIQUE", ErrSyntax)
		}
		if len(stmt.Columns) != 1 {
			return meta, false, fmt.Errorf("%w: VECTOR index requires exactly one column, got %d", ErrSyntax, len(stmt.Columns))
		}
		if stmt.Columns[0].Desc {
			return meta, false, fmt.Errorf("%w: VECTOR index column %q cannot specify DESC", ErrSyntax, stmt.Columns[0].Column)
		}
		def := collections.VectorIndexDefinition{
			Name:   stmt.Name,
			Field:  stmt.Columns[0].Column,
			Metric: collections.VectorMetricCosine,
		}
		hasDim := false
		for _, opt := range stmt.Options {
			if opt.Key == "quantization" || opt.Key == "quantized" {
				qDefs, err := parseDDLVectorQuantizationOption(opt)
				if err != nil {
					return meta, false, err
				}
				def.QuantizedIndexes = qDefs
				continue
			}
			if opt.IsList {
				return meta, false, fmt.Errorf("treedb/sql: CREATE VECTOR INDEX option %q does not accept a list", opt.Key)
			}
			switch opt.Key {
			case "dimensions", "dim", "vector_dim":
				if hasDim {
					return meta, false, fmt.Errorf("treedb/sql: duplicate dimension option %q in CREATE VECTOR INDEX", opt.Key)
				}
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.Dimensions = n
				hasDim = true
			case "metric":
				m, err := parseDDLVectorMetric(opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.Metric = m
			case "strategy":
				def.Strategy = collections.VectorIndexStrategy(strings.ToLower(strings.TrimSpace(opt.Value)))
			case "m":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.M = n
			case "ef_construction":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.EfConstruction = n
			case "ef_search":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.EfSearch = n
			case "online_delta_max_vectors":
				n, err := parseDDLPositiveInt(opt.Key, opt.Value)
				if err != nil {
					return meta, false, err
				}
				def.OnlineDeltaMaxVectors = n
			default:
				return meta, false, fmt.Errorf("treedb/sql: unsupported CREATE VECTOR INDEX option %q", opt.Key)
			}
		}
		if len(def.QuantizedIndexes) > 0 && def.Strategy == "" {
			def.Strategy = collections.VectorIndexStrategyColumnGraph
		}
		if def.Dimensions <= 0 {
			if layout, layoutErr := collections.ResolveTypedStorageLayout(meta); layoutErr == nil {
				for _, f := range layout.Fields {
					if (f.Name == def.Field || f.Path == def.Field) && f.VectorDims > 0 {
						def.Dimensions = f.VectorDims
						break
					}
				}
			}
			if def.Dimensions <= 0 && meta.Options.ColumnSidecars != nil {
				for _, c := range meta.Options.ColumnSidecars.Columns {
					if (c.Name == def.Field || c.Path == def.Field) && c.VectorDims > 0 {
						def.Dimensions = c.VectorDims
						break
					}
				}
			}
		}
		if def.Dimensions <= 0 {
			return meta, false, fmt.Errorf("treedb/sql: CREATE VECTOR INDEX %q requires WITH (dimensions = N)", stmt.Name)
		}
		for _, existing := range meta.VectorIndexes {
			if existing.Name == stmt.Name {
				if stmt.IfNotExists {
					return meta, true, nil
				}
				return meta, false, fmt.Errorf("treedb/sql: vector index %q already exists on table %q", stmt.Name, stmt.Table)
			}
		}
		meta.VectorIndexes = append(append([]collections.VectorIndexDefinition(nil), meta.VectorIndexes...), def)
		return meta, false, nil

	default:
		return meta, false, fmt.Errorf("%w: unsupported index kind", ErrUnsupportedSQL)
	}
}

func stageDropIndexOnMeta(meta collections.CollectionMeta, stmt *DropIndexStmt) (collections.CollectionMeta, bool, error) {
	if stmt == nil {
		return meta, false, fmt.Errorf("%w: nil DROP INDEX statement", ErrSyntax)
	}
	if isReservedInternalCollection(stmt.Table) {
		return meta, false, fmt.Errorf("treedb/sql: cannot drop index on reserved collection %q", stmt.Table)
	}
	for i, idx := range meta.Indexes {
		if idx.Name == stmt.Name {
			next := make([]collections.IndexDefinition, 0, len(meta.Indexes)-1)
			next = append(next, meta.Indexes[:i]...)
			next = append(next, meta.Indexes[i+1:]...)
			meta.Indexes = next
			return meta, true, nil
		}
	}
	for i, idx := range meta.VectorIndexes {
		if idx.Name == stmt.Name {
			next := make([]collections.VectorIndexDefinition, 0, len(meta.VectorIndexes)-1)
			next = append(next, meta.VectorIndexes[:i]...)
			next = append(next, meta.VectorIndexes[i+1:]...)
			meta.VectorIndexes = next
			return meta, true, nil
		}
	}
	for i, idx := range meta.TextIndexes {
		if idx.Name == stmt.Name {
			next := make([]collections.TextIndexDefinition, 0, len(meta.TextIndexes)-1)
			next = append(next, meta.TextIndexes[:i]...)
			next = append(next, meta.TextIndexes[i+1:]...)
			meta.TextIndexes = next
			return meta, true, nil
		}
	}
	if stmt.IfExists {
		return meta, false, nil
	}
	return meta, false, fmt.Errorf("%w: index %q does not exist on table %q", collections.ErrIndexNotFound, stmt.Name, stmt.Table)
}
