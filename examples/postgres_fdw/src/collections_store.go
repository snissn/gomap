package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	td "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/query"
)

const (
	collOpPrefix byte = 'E'

	collSubOpen          byte = 1
	collSubGet           byte = 2
	collSubMutBatch      byte = 3
	collSubQueryOpen     byte = 4
	collSubQueryNext     byte = 5
	collSubQueryClose    byte = 6
	collSubTxnEnd        byte = 7
	collSubRebuildVector byte = 8
	collSubMultiGet      byte = 9

	wireEngineRow      byte = 1
	wireEngineDocument byte = 2
	wireEngineColumn   byte = 3
	wireEngineHybrid   byte = 4
	wireEngineVector   byte = 5

	colTypeInt8        byte = 1
	colTypeInt4        byte = 2
	colTypeFloat8      byte = 3
	colTypeBool        byte = 4
	colTypeText        byte = 5
	colTypeBytea       byte = 6
	colTypeJSONB       byte = 7
	colTypeFloat4Array byte = 8
	colTypeNumericText byte = 9

	collFlagWrite           byte = 0x01
	collFlagExplicitTxn     byte = 0x02
	collFlagOneShot         byte = 0x04
	collFlagDeleteReturning byte = 0x08
	collFlagNoCreate        byte = 0x10
	collFlagAutocommitRO    byte = 0x20

	collQueryFlagExplicitTxn byte = 0x01
	collQueryFlagOneShot     byte = 0x02
	collQueryFlagExplainOnly byte = 0x04
	collQueryFlagIsAgg       byte = 0x08
	collQueryFlagIsVector    byte = 0x10

	collAggGroupKey  byte = 0
	collAggCountStar byte = 1
	collAggCount     byte = 2
	collAggSum       byte = 3
	collAggMin       byte = 4
	collAggMax       byte = 5
	collAggAvg       byte = 6

	collPredEq        byte = 1
	collPredNeq       byte = 2
	collPredLt        byte = 3
	collPredLte       byte = 4
	collPredGt        byte = 5
	collPredGte       byte = 6
	collPredIsNull    byte = 7
	collPredIsNotNull byte = 8

	collLitNone    byte = 0
	collLitInt64   byte = 1
	collLitFloat64 byte = 2
	collLitBool    byte = 3
	collLitText    byte = 4

	collMutInsert byte = 1
	collMutUpdate byte = 2
	collMutDelete byte = 3

	collColStar  uint16 = 0xFFFF
	collColScore uint16 = 0xFFFE

	collMaxStagingBytes     int64  = 64 << 20 // 64 MiB bounded transaction staging buffer
	collMaxFloat4Elems      uint32 = 65536
	collMaxQueryMemoryBytes int64  = 512 << 20 // 512 MiB working memory for non-streaming sorts/groups
	collMaxQueryResultBytes int64  = 512 << 20 // 512 MiB materialized result ceiling for non-streaming queries
	collSchemaKeyPrefix            = "\xff__pgfdw_schema__/"

	// Sentinel JSON string encoding JSONB 'null'::jsonb in EngineRow (RowColJSON),
	// where TD1D otherwise merges JSON null with SQL NULL. PostgreSQL jsonb
	// strictly forbids U+0000 in keys or string values, so this sentinel can
	// never collide with any user jsonb datum.
	pgfdwJSONBNullSentinelStr = "\x00pgfdw_jsonb_null"
)

var pgfdwJSONBNullSentinelJSON = []byte(`"\u0000pgfdw_jsonb_null"`)

var (
	errPKOutOfRange = errors.New("primary key out of int4 range")
	errEmptyTextPK  = errors.New("ERR_UNSUPPORTED: text primary key cannot be empty")
)

// fdwOwner manages the legacy KV TreeDB and lazily opens the shared
// CollectionManager backend under <dir>/collections when a collection engine
// is first accessed, preserving zero overhead for legacy engine='kv'.
type fdwOwner struct {
	dir string
	db  *td.DB

	colMu       sync.Mutex
	colBackend  *backenddb.DB
	colCleanup  func() error
	colMgr      *collections.CollectionManager
	colHandles  map[string]*collEntry
	colVersions map[string]*atomic.Uint64
}

type fdwTypedColBinding struct {
	name    string
	specIdx int
	isVec   bool
	dims    int
}

type collEntry struct {
	mu                      sync.RWMutex
	spec                    fdwTableSpec
	col                     *collections.Collection
	engine                  collections.CollectionEngine
	useRowAPI               bool
	isTemplateV1            bool
	vectorIndexName         string
	vectorMetric            collections.VectorMetric
	useTypedBatchAdmission  bool
	typedCols               []fdwTypedColBinding
	typedRetainedCols       []fdwColumnSpec
	typedRetainedSpecIdxs   []int
	useValidatedFloat32Proj bool
	vecColIdx               int
	vecColDims              int
	version                 *atomic.Uint64

	vecSearcherMu         sync.Mutex
	vecSearcherPool       []*collections.VectorIndexSearcher
	vecSearcherVer        uint64
	vecSearcherReadySet   bool
	vecSearcherReady      bool
	vecSearcherReadyVer   uint64
	vecFilterCacheVer     uint64
	vecOrdinalFilterCache map[string]*collections.VectorIndexOrdinalFilter
}

func (e *collEntry) vectorDefaultEfSearch() int {
	if e != nil && e.col != nil && e.vectorIndexName != "" {
		meta := e.col.Meta()
		{
			for _, vi := range meta.VectorIndexes {
				if vi.Name == e.vectorIndexName && vi.EfSearch > 0 {
					return vi.EfSearch
				}
			}
		}
	}
	return 64
}

func (e *collEntry) closeVectorSearcherLocked() {
	e.vecSearcherMu.Lock()
	for _, s := range e.vecSearcherPool {
		if s != nil {
			_ = s.Close()
		}
	}
	e.vecSearcherPool = nil
	e.vecSearcherVer = 0
	e.vecSearcherReadySet = false
	e.vecSearcherReady = false
	e.vecSearcherReadyVer = 0
	e.vecOrdinalFilterCache = nil
	e.vecFilterCacheVer = 0
	e.vecSearcherMu.Unlock()
}

// prewarmVectorSearchersLocked pre-opens up to min(4, GOMAXPROCS) pooled
// VectorIndexSearchers for the current version after a clean vector rebuild so
// concurrent queries do not pay cold searcher-open latency on their first call.
// Caller must hold e.mu.Lock().
func (e *collEntry) prewarmVectorSearchersLocked() {
	if e.vectorIndexName == "" {
		return
	}
	target := runtime.GOMAXPROCS(0)
	if target > 4 {
		target = 4
	}
	if target < 1 {
		target = 1
	}
	curVer := e.version.Load()
	st, err := e.col.VectorIndexStatus(e.vectorIndexName)
	isReady := err == nil && !st.RebuildNeeded && !st.OnlineDeltaActive && st.OnlineDeltaVectors == 0 && st.OnlineDeltaTombstones == 0
	if !isReady {
		return
	}
	warmed := make([]*collections.VectorIndexSearcher, 0, target)
	for i := 0; i < target; i++ {
		s, oerr := e.col.OpenVectorIndexSearcher(collections.VectorIndexSearcherOptions{
			IndexName: e.vectorIndexName,
		})
		if oerr != nil {
			break
		}
		warmed = append(warmed, s)
	}
	e.vecSearcherMu.Lock()
	for _, old := range e.vecSearcherPool {
		if old != nil {
			_ = old.Close()
		}
	}
	e.vecSearcherPool = warmed
	e.vecSearcherVer = curVer
	e.vecSearcherReadySet = true
	e.vecSearcherReadyVer = curVer
	e.vecSearcherReady = true
	e.vecSearcherMu.Unlock()
}

// acquireVectorSearcherUnderRLock returns a pooled VectorIndexSearcher for the
// current entry version when the HNSW graph is cleanly built with zero online deltas.
// Caller must hold e.mu.RLock() and call releaseVectorSearcher(s, ver) when done.
// Returns (nil, 0, nil) if online deltas or rebuild needed.
func (e *collEntry) acquireVectorSearcherUnderRLock() (*collections.VectorIndexSearcher, uint64, error) {
	if e.vectorIndexName == "" {
		return nil, 0, nil
	}
	curVer := e.version.Load()
	e.vecSearcherMu.Lock()
	if e.vecSearcherVer != curVer {
		for _, s := range e.vecSearcherPool {
			if s != nil {
				_ = s.Close()
			}
		}
		e.vecSearcherPool = nil
		e.vecSearcherVer = curVer
	}
	if n := len(e.vecSearcherPool); n > 0 {
		s := e.vecSearcherPool[n-1]
		e.vecSearcherPool[n-1] = nil
		e.vecSearcherPool = e.vecSearcherPool[:n-1]
		e.vecSearcherMu.Unlock()
		return s, curVer, nil
	}
	readyKnown := e.vecSearcherReadySet && e.vecSearcherReadyVer == curVer
	ready := e.vecSearcherReady
	e.vecSearcherMu.Unlock()

	if readyKnown && !ready {
		return nil, 0, nil
	}
	if !readyKnown {
		st, err := e.col.VectorIndexStatus(e.vectorIndexName)
		isReady := err == nil && !st.RebuildNeeded && !st.OnlineDeltaActive && st.OnlineDeltaVectors == 0 && st.OnlineDeltaTombstones == 0
		e.vecSearcherMu.Lock()
		if e.version.Load() == curVer {
			e.vecSearcherReadySet = true
			e.vecSearcherReadyVer = curVer
			e.vecSearcherReady = isReady
		}
		e.vecSearcherMu.Unlock()
		if !isReady {
			return nil, 0, nil
		}
	}
	s, err := e.col.OpenVectorIndexSearcher(collections.VectorIndexSearcherOptions{
		IndexName: e.vectorIndexName,
	})
	if err != nil {
		if errors.Is(err, collections.ErrVectorIndexSearchUnavailable) {
			return nil, 0, nil
		}
		return nil, 0, err
	}
	return s, curVer, nil
}

func (e *collEntry) releaseVectorSearcher(s *collections.VectorIndexSearcher, ver uint64) {
	if s == nil {
		return
	}
	maxPool := runtime.GOMAXPROCS(0) * 2
	if maxPool < 8 {
		maxPool = 8
	}
	e.vecSearcherMu.Lock()
	if ver == e.vecSearcherVer && e.version.Load() == ver && len(e.vecSearcherPool) < maxPool {
		e.vecSearcherPool = append(e.vecSearcherPool, s)
		e.vecSearcherMu.Unlock()
		return
	}
	e.vecSearcherMu.Unlock()
	_ = s.Close()
}

// getOrEvalVecOrdinalFilterUnderRLock resolves indexed scalar equality predicates
// into a version-cached immutable VectorIndexOrdinalFilter compiled against s's
// already-open prepared search pack. Returns (nil, false) if any predicate is
// not an indexed equality or cannot be compiled against the search pack.
type wirePredSpec struct {
	colIdx  uint16
	jpath   string
	op      byte
	litType byte
	i64     int64
	f64     float64
	b       bool
	str     string
}

func (e *collEntry) getOrEvalVecOrdinalFilterUnderRLock(ctx context.Context, searcher *collections.VectorIndexSearcher, preds []wirePredSpec) (*collections.VectorIndexOrdinalFilter, bool) {
	if len(preds) == 0 || searcher == nil || e.col == nil {
		return nil, false
	}
	metaIndexes := e.col.Meta().Indexes
	if len(metaIndexes) == 0 {
		return nil, false
	}
	idxByField := make(map[string]collections.IndexDefinition, len(metaIndexes))
	for _, d := range metaIndexes {
		if len(d.Components) <= 1 && !d.Sparse && d.PartialFilter == nil {
			idxByField[d.Field] = d
		}
	}
	var keyBuf strings.Builder
	indexPreds := make([]collections.IndexedScalarPredicate, 0, len(preds))
	for _, wp := range preds {
		if wp.op != collPredEq || wp.jpath != "" || int(wp.colIdx) >= len(e.spec.Columns) {
			return nil, false
		}
		col := e.spec.Columns[wp.colIdx]
		idef, ok := idxByField[col.Name]
		if !ok {
			return nil, false
		}
		var val any
		switch idef.ValueType {
		case collections.IndexValueInt64:
			if (col.Type != colTypeInt8 && col.Type != colTypeInt4) || wp.litType != collLitInt64 {
				return nil, false
			}
			val = wp.i64
			fmt.Fprintf(&keyBuf, "%s=i:%d;", idef.Name, wp.i64)
		case collections.IndexValueDouble:
			// Only allow double index on float8 columns (never int8 where >2^53 collides).
			if col.Type != colTypeFloat8 {
				return nil, false
			}
			if wp.litType == collLitFloat64 {
				if math.IsNaN(wp.f64) {
					return nil, false
				}
				val = wp.f64
			} else if wp.litType == collLitInt64 {
				val = float64(wp.i64)
			} else {
				return nil, false
			}
			fmt.Fprintf(&keyBuf, "%s=f:%x;", idef.Name, math.Float64bits(val.(float64)))
		case collections.IndexValueBool:
			if col.Type != colTypeBool || wp.litType != collLitBool {
				return nil, false
			}
			val = wp.b
			fmt.Fprintf(&keyBuf, "%s=b:%t;", idef.Name, wp.b)
		case collections.IndexValueString:
			if col.Type != colTypeText || wp.litType != collLitText {
				return nil, false
			}
			val = wp.str
			fmt.Fprintf(&keyBuf, "%s=s:%d:%s;", idef.Name, len(wp.str), wp.str)
		default:
			return nil, false
		}
		indexPreds = append(indexPreds, collections.IndexedScalarPredicate{
			IndexName: idef.Name,
			Op:        collections.IndexedPredicateEq,
			Value:     val,
		})
	}
	cacheKey := keyBuf.String()
	curVer := e.version.Load()
	e.vecSearcherMu.Lock()
	if e.vecFilterCacheVer == curVer && e.vecOrdinalFilterCache != nil {
		if ordFilter, ok := e.vecOrdinalFilterCache[cacheKey]; ok {
			e.vecSearcherMu.Unlock()
			return ordFilter, true
		}
	}
	e.vecSearcherMu.Unlock()

	var allowSet collections.SortedDocIDSet
	for i, ip := range indexPreds {
		idSet, ierr := e.col.EvaluateIndexPredicate(ctx, ip)
		if ierr != nil {
			return nil, false
		}
		if i == 0 {
			allowSet = idSet
		} else {
			prev := make(map[string]struct{}, len(allowSet.IDs))
			for _, id := range allowSet.IDs {
				prev[string(id)] = struct{}{}
			}
			var inter [][]byte
			for _, id := range idSet.IDs {
				if _, ok := prev[string(id)]; ok {
					inter = append(inter, id)
				}
			}
			allowSet = collections.NewSortedDocIDSet(inter)
		}
		if len(allowSet.IDs) == 0 {
			break
		}
	}

	ordFilter, cerr := searcher.CompileOrdinalFilter(allowSet)
	if cerr != nil || ordFilter == nil {
		return nil, false
	}

	e.vecSearcherMu.Lock()
	if e.version.Load() == curVer {
		if e.vecFilterCacheVer != curVer || e.vecOrdinalFilterCache == nil {
			e.vecFilterCacheVer = curVer
			e.vecOrdinalFilterCache = make(map[string]*collections.VectorIndexOrdinalFilter, 16)
		}
		if len(e.vecOrdinalFilterCache) >= 64 {
			clear(e.vecOrdinalFilterCache)
		}
		e.vecOrdinalFilterCache[cacheKey] = ordFilter
	}
	e.vecSearcherMu.Unlock()
	return ordFilter, true
}

type fdwColumnSpec struct {
	Name    string `json:"name"`
	Type    byte   `json:"type"`
	NotNull bool   `json:"not_null"`
}

type fdwTableSpec struct {
	Store                  string          `json:"store"`
	Engine                 byte            `json:"engine"`
	PKIdx                  uint16          `json:"pk_idx"`
	DocFormat              string          `json:"doc_format,omitempty"`
	IndexesOpt             string          `json:"indexes_opt,omitempty"`
	ColumnsOpt             string          `json:"columns_opt,omitempty"`
	SortKeyOpt             string          `json:"sort_key_opt,omitempty"`
	VectorCol              string          `json:"vector_col,omitempty"`
	VectorDim              uint32          `json:"vector_dim,omitempty"`
	VectorMetric           string          `json:"vector_metric,omitempty"`
	VectorQuant            string          `json:"vector_quant,omitempty"`
	VectorRerankCandidates uint32          `json:"vector_rerank_candidates,omitempty"`
	VectorM                uint32          `json:"vector_m,omitempty"`
	VectorEfConstruction   uint32          `json:"vector_ef_construction,omitempty"`
	VectorRepresentation   string          `json:"vector_representation,omitempty"`
	Columns                []fdwColumnSpec `json:"columns"`
}

func openFDWOwner(dir string) (*fdwOwner, error) {
	db, err := td.Open(defaultOwnerOptions(dir))
	if err != nil {
		return nil, err
	}
	return &fdwOwner{
		dir:         dir,
		db:          db,
		colHandles:  make(map[string]*collEntry),
		colVersions: make(map[string]*atomic.Uint64),
	}, nil
}

func (o *fdwOwner) Close() error {
	if o == nil {
		return nil
	}
	var errs []error
	o.colMu.Lock()
	for _, e := range o.colHandles {
		e.closeVectorSearcherLocked()
	}
	if o.colMgr != nil {
		if err := o.colMgr.Close(); err != nil {
			errs = append(errs, err)
		}
		o.colMgr = nil
	}
	if o.colCleanup != nil {
		if err := o.colCleanup(); err != nil {
			errs = append(errs, err)
		}
		o.colCleanup = nil
		o.colBackend = nil
	}
	o.colMu.Unlock()
	if o.db != nil {
		if err := o.db.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (o *fdwOwner) ensureCollectionsLocked() error {
	if o.colMgr != nil {
		return nil
	}
	if o.dir == "" {
		return errors.New("ERR_UNSUPPORTED: collection engines require a persistent owner directory")
	}
	colDir := filepath.Join(o.dir, "collections")
	if err := os.MkdirAll(colDir, 0o700); err != nil {
		return fmt.Errorf("create collections dir: %w", err)
	}
	opts := td.OptionsFor(td.ProfileCommandWALDurable, colDir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.ValueLog.PointerThreshold = defaultPointerThreshold
	opts.ValueLog.Compression = td.ValueLogCompressionOff
	backend, cleanup, err := td.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		return fmt.Errorf("open collections backend: %w", err)
	}
	o.colBackend = backend
	o.colCleanup = cleanup
	o.colMgr = collections.NewCollectionManager(backend)
	return nil
}

func wireEngineToCollectionEngine(e byte) (collections.CollectionEngine, error) {
	switch e {
	case wireEngineRow:
		return collections.EngineRow, nil
	case wireEngineDocument:
		return collections.EngineDocument, nil
	case wireEngineColumn:
		return collections.EngineColumn, nil
	case wireEngineHybrid:
		return collections.EngineHybrid, nil
	case wireEngineVector:
		return collections.EngineVector, nil
	default:
		return collections.EngineDefault, fmt.Errorf("ERR_UNSUPPORTED: unknown wire engine code %d", e)
	}
}

func pgTypeToRowColType(typ byte) (collections.RowColumnType, error) {
	switch typ {
	case colTypeInt8, colTypeInt4:
		return collections.RowColInt64, nil
	case colTypeFloat8:
		return collections.RowColFloat64, nil
	case colTypeBool:
		return collections.RowColBool, nil
	case colTypeText:
		return collections.RowColString, nil
	case colTypeBytea:
		return collections.RowColBytes, nil
	case colTypeJSONB:
		return collections.RowColJSON, nil
	case colTypeFloat4Array:
		return collections.RowColFloat32Vector, nil
	default:
		return "", fmt.Errorf("ERR_UNSUPPORTED: unsupported column type code %d", typ)
	}
}

func pgTypeToColumnStoreType(typ byte) (collections.ColumnStoreValueType, error) {
	switch typ {
	case colTypeInt8, colTypeInt4:
		return collections.ColumnStoreValueInt64, nil
	case colTypeFloat8:
		return collections.ColumnStoreValueDouble, nil
	case colTypeBool:
		return collections.ColumnStoreValueBool, nil
	case colTypeText:
		return collections.ColumnStoreValueString, nil
	case colTypeFloat4Array:
		return collections.ColumnStoreValueFloat32Vector, nil
	default:
		return "", fmt.Errorf("ERR_UNSUPPORTED: column type code %d cannot be projected into typed column store", typ)
	}
}

func parseColumnStoreTypeString(raw string) (collections.ColumnStoreValueType, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "int64", "bigint", "int8", "int", "int4", "integer":
		return collections.ColumnStoreValueInt64, nil
	case "double", "float8", "float64", "float":
		return collections.ColumnStoreValueDouble, nil
	case "bool", "boolean":
		return collections.ColumnStoreValueBool, nil
	case "string", "text", "varchar":
		return collections.ColumnStoreValueString, nil
	default:
		return "", fmt.Errorf("ERR_UNSUPPORTED: unsupported column store type %q", raw)
	}
}

func parseVectorMetricOpt(raw string) (collections.VectorMetric, string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "cosine":
		return collections.VectorMetricCosine, "cosine", nil
	case "l2", "euclidean":
		return collections.VectorMetricL2, "l2", nil
	case "ip", "dot", "inner_product":
		return collections.VectorMetricInnerProduct, "inner_product", nil
	default:
		return 0, "", fmt.Errorf("ERR_UNSUPPORTED: unsupported vector metric %q", raw)
	}
}

func parseVectorQuantOpt(raw string) ([]collections.QuantizedVectorIndexDefinition, string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, "none") {
		return nil, "", nil
	}
	var defs []collections.QuantizedVectorIndexDefinition
	var names []string
	seen := make(map[string]struct{}, 2)
	for _, part := range strings.Split(trimmed, ",") {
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
		case "rabitq_1bit_fastscan", "fastscan", "rabitq_fastscan":
			name = "rabitq_1bit_fastscan"
			codec = collections.QuantizedVectorCodecRaBitQ1BitFastScan
		case "sq4":
			name = "sq4"
			codec = collections.QuantizedVectorCodecSQ4
		case "fp8_e4m3", "fp8":
			name = "fp8_e4m3"
			codec = collections.QuantizedVectorCodecFP8E4M3
		default:
			return nil, "", fmt.Errorf("ERR_UNSUPPORTED: unsupported vector_quant codec %q (expected none, scalar_u8, float16, bfloat16, fp8_e4m3, sq4, rabitq_1bit, rabitq_1bit_fastscan)", part)
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
		defs = append(defs, collections.QuantizedVectorIndexDefinition{
			Name:    name,
			Codec:   codec,
			Version: 1,
		})
	}
	return defs, strings.Join(names, ","), nil
}

func isOneBitQuantCodec(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "rabitq_1bit", "rabitq_1bit_fastscan", "brq_1bit":
		return true
	default:
		return false
	}
}

func resolveVectorQueryModeOptions(
	spec fdwTableSpec,
	runtimeMode string,
	runtimeQuantIdx string,
	runtimeRerank uint32,
	topK int,
) (collections.VectorIndexQueryMode, string, int, error) {
	declaredDefs, _, err := parseVectorQuantOpt(spec.VectorQuant)
	if err != nil {
		return "", "", 0, err
	}
	modeStr := strings.ToLower(strings.TrimSpace(runtimeMode))
	qIdx := strings.ToLower(strings.TrimSpace(runtimeQuantIdx))
	switch qIdx {
	case "sq8":
		qIdx = "scalar_u8"
	case "fp16":
		qIdx = "float16"
	case "bf16":
		qIdx = "bfloat16"
	case "rabitq":
		qIdx = "rabitq_1bit"
	case "fastscan", "rabitq_fastscan":
		qIdx = "rabitq_1bit_fastscan"
	case "fp8":
		qIdx = "fp8_e4m3"
	}
	switch modeStr {
	case "", "auto":
		if len(declaredDefs) == 0 {
			return collections.VectorIndexQueryModeExact, "", 0, nil
		}
		modeStr = "quantized_rerank"
	case "exact":
		return collections.VectorIndexQueryModeExact, "", 0, nil
	case "quantized_rerank", "quantized_only":
	default:
		return "", "", 0, fmt.Errorf("ERR_UNSUPPORTED: unsupported vector_query_mode %q", runtimeMode)
	}
	if len(declaredDefs) == 0 {
		return "", "", 0, fmt.Errorf("ERR_UNSUPPORTED: vector_query_mode %q requires table option vector_quant", modeStr)
	}
	if qIdx == "" {
		qIdx = declaredDefs[0].Name
	} else {
		found := false
		for _, d := range declaredDefs {
			if d.Name == qIdx {
				found = true
				break
			}
		}
		if !found {
			return "", "", 0, fmt.Errorf("ERR_UNSUPPORTED: vector_quant_index %q not declared on table (vector_quant=%q)", qIdx, spec.VectorQuant)
		}
	}
	if modeStr == "quantized_only" {
		return collections.VectorIndexQueryModeQuantizedOnly, qIdx, 0, nil
	}
	rerank := int(runtimeRerank)
	if rerank <= 0 {
		rerank = int(spec.VectorRerankCandidates)
	}
	if rerank <= 0 {
		if isOneBitQuantCodec(qIdx) {
			if spec.VectorDim >= 512 {
				rerank = topK * 16
				if rerank < 160 {
					rerank = 160
				}
			} else {
				rerank = topK * 12
				if rerank < 128 {
					rerank = 128
				}
			}
		} else if spec.VectorDim >= 512 {
			rerank = topK * 8
			if rerank < 96 {
				rerank = 96
			}
		} else {
			rerank = topK * 4
			if rerank < 64 {
				rerank = 64
			}
		}
	}
	if rerank < topK {
		rerank = topK
	}
	return collections.VectorIndexQueryModeQuantizedRerank, qIdx, rerank, nil
}

func parseVectorRepresentationOpt(raw string) (collections.VectorIndexRepresentation, string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "legacy":
		return "", "", nil
	case string(collections.VectorIndexRepresentationCosineNormalizedF32V1):
		return collections.VectorIndexRepresentationCosineNormalizedF32V1, string(collections.VectorIndexRepresentationCosineNormalizedF32V1), nil
	default:
		return "", "", fmt.Errorf("ERR_UNSUPPORTED: unsupported vector_representation %q (expected legacy or cosine_normalized_f32_v1)", raw)
	}
}

func parseDocFormatOpt(raw string) (collections.DocumentFormat, string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return collections.DocumentFormatDefault, "", nil
	case "json":
		return collections.DocumentFormatJSON, "json", nil
	case "template-v1", "template_v1":
		return collections.DocumentFormatTemplateV1, "template_v1", nil
	case "bson":
		return "", "", errors.New("ERR_UNSUPPORTED: document_format 'bson' is not supported by postgres_fdw; use 'template_v1' or 'json'")
	default:
		return "", "", fmt.Errorf("ERR_UNSUPPORTED: unsupported document_format %q", raw)
	}
}

func normalizeTableSpec(spec fdwTableSpec) (fdwTableSpec, error) {
	if spec.Store == "" || len(spec.Store) > 48 {
		return spec, errors.New("invalid store name")
	}
	if len(spec.Columns) == 0 {
		return spec, errors.New("ERR_UNSUPPORTED: foreign table must have at least one column")
	}
	for _, c := range spec.Columns {
		if c.Name == "" || c.Name == "_id" || c.Name == "_score" || c.Name == "_doc" || strings.Contains(c.Name, ".") {
			return spec, fmt.Errorf("ERR_UNSUPPORTED: unsupported collection column name %q (reserved virtual names _id/_score/_doc and dotted names are forbidden)", c.Name)
		}
	}
	_, normDocFormat, err := parseDocFormatOpt(spec.DocFormat)
	if err != nil {
		return spec, err
	}
	spec.DocFormat = normDocFormat
	if int(spec.PKIdx) >= len(spec.Columns) {
		return spec, fmt.Errorf("invalid pk index %d", spec.PKIdx)
	}
	pkCol := spec.Columns[spec.PKIdx]
	if pkCol.Type != colTypeInt8 && pkCol.Type != colTypeInt4 && pkCol.Type != colTypeText {
		return spec, fmt.Errorf("ERR_UNSUPPORTED: primary key column %q must be int8, int4, or text", pkCol.Name)
	}
	if spec.VectorCol != "" {
		_, normMetric, err := parseVectorMetricOpt(spec.VectorMetric)
		if err != nil {
			return spec, err
		}
		spec.VectorMetric = normMetric
		if spec.VectorDim == 0 || spec.VectorDim > 65536 {
			return spec, fmt.Errorf("ERR_UNSUPPORTED: invalid vector_dim %d", spec.VectorDim)
		}
		foundVec := false
		for _, c := range spec.Columns {
			if c.Name == spec.VectorCol {
				if c.Type != colTypeFloat4Array {
					return spec, fmt.Errorf("ERR_UNSUPPORTED: vector_col %q must have type float4[]", spec.VectorCol)
				}
				foundVec = true
				break
			}
		}
		if !foundVec {
			return spec, fmt.Errorf("ERR_UNSUPPORTED: vector_col %q not found in foreign table", spec.VectorCol)
		}
		_, normQuant, qerr := parseVectorQuantOpt(spec.VectorQuant)
		if qerr != nil {
			return spec, qerr
		}
		spec.VectorQuant = normQuant
		vecRep, normRep, rerr := parseVectorRepresentationOpt(spec.VectorRepresentation)
		if rerr != nil {
			return spec, rerr
		}
		if vecRep == collections.VectorIndexRepresentationCosineNormalizedF32V1 {
			if spec.Engine != wireEngineVector {
				return spec, errors.New("ERR_UNSUPPORTED: vector_representation cosine_normalized_f32_v1 requires engine='vector'")
			}
			if spec.VectorMetric != "" && spec.VectorMetric != "cosine" {
				return spec, fmt.Errorf("ERR_UNSUPPORTED: vector_representation cosine_normalized_f32_v1 requires metric='cosine', got %q", spec.VectorMetric)
			}
			if int(spec.PKIdx) >= len(spec.Columns) || spec.Columns[spec.PKIdx].Name != "id" {
				return spec, errors.New("ERR_UNSUPPORTED: vector_representation cosine_normalized_f32_v1 requires primary key column named 'id'")
			}
			for _, c := range spec.Columns {
				if c.Name == spec.VectorCol && !c.NotNull {
					return spec, fmt.Errorf("ERR_UNSUPPORTED: vector_representation cosine_normalized_f32_v1 requires vector_col %q to be NOT NULL", spec.VectorCol)
				}
			}
		}
		spec.VectorRepresentation = normRep
	} else if spec.Engine == wireEngineVector {
		return spec, errors.New("ERR_UNSUPPORTED: vector engine requires vector_col and vector_dim")
	} else if strings.TrimSpace(spec.VectorRepresentation) != "" {
		return spec, errors.New("ERR_UNSUPPORTED: vector_representation requires vector_col")
	}
	return spec, nil
}

func specsEqual(a, b fdwTableSpec) bool {
	if a.Store != b.Store || a.Engine != b.Engine || a.PKIdx != b.PKIdx ||
		a.DocFormat != b.DocFormat || a.IndexesOpt != b.IndexesOpt ||
		a.ColumnsOpt != b.ColumnsOpt || a.SortKeyOpt != b.SortKeyOpt ||
		a.VectorCol != b.VectorCol || a.VectorDim != b.VectorDim ||
		a.VectorMetric != b.VectorMetric || a.VectorQuant != b.VectorQuant ||
		a.VectorRerankCandidates != b.VectorRerankCandidates ||
		a.VectorM != b.VectorM || a.VectorEfConstruction != b.VectorEfConstruction ||
		a.VectorRepresentation != b.VectorRepresentation ||
		len(a.Columns) != len(b.Columns) {
		return false
	}
	for i := range a.Columns {
		if a.Columns[i] != b.Columns[i] {
			return false
		}
	}
	return true
}

func parseColumnsAndSortKey(spec fdwTableSpec) ([]collections.ColumnStoreColumn, []collections.ColumnSortKey, bool, error) {
	if strings.TrimSpace(spec.ColumnsOpt) == "" {
		return nil, nil, false, nil
	}
	colByName := make(map[string]fdwColumnSpec, len(spec.Columns))
	for _, c := range spec.Columns {
		colByName[c.Name] = c
	}
	parts := strings.Split(spec.ColumnsOpt, ",")
	cols := make([]collections.ColumnStoreColumn, 0, len(parts))
	colNames := make(map[string]struct{}, len(parts))
	hasNestedPath := false
	for _, raw := range parts {
		item := strings.TrimSpace(raw)
		if item == "" {
			continue
		}
		var name, path string
		var vt collections.ColumnStoreValueType
		var err error
		explicitNotNull := false
		if colon := strings.IndexByte(item, ':'); colon >= 0 {
			lhs := strings.TrimSpace(item[:colon])
			rhs := strings.TrimSpace(item[colon+1:])
			if strings.HasSuffix(rhs, "!") {
				explicitNotNull = true
				rhs = strings.TrimSpace(strings.TrimSuffix(rhs, "!"))
			} else if subColon := strings.IndexByte(rhs, ':'); subColon >= 0 {
				mod := strings.ToLower(strings.TrimSpace(rhs[subColon+1:]))
				rhs = strings.TrimSpace(rhs[:subColon])
				switch mod {
				case "not_null", "notnull":
					explicitNotNull = true
				case "null", "nullable":
					explicitNotNull = false
				default:
					return nil, nil, false, fmt.Errorf("ERR_UNSUPPORTED: unsupported column modifier %q", mod)
				}
			}
			vt, err = parseColumnStoreTypeString(rhs)
			if err != nil {
				return nil, nil, false, err
			}
			if eq := strings.IndexByte(lhs, '='); eq >= 0 {
				name = strings.TrimSpace(lhs[:eq])
				path = strings.TrimSpace(lhs[eq+1:])
			} else {
				path = lhs
				name = strings.ReplaceAll(lhs, ".", "_")
			}
			if strings.ContainsRune(path, '.') {
				hasNestedPath = true
			}
		} else {
			path = item
			name = item
			pgCol, ok := colByName[item]
			if !ok {
				return nil, nil, false, fmt.Errorf("ERR_UNSUPPORTED: columns option references unknown column %q (specify path:type for JSONB nested fields)", item)
			}
			vt, err = pgTypeToColumnStoreType(pgCol.Type)
			if err != nil {
				return nil, nil, false, err
			}
		}
		if name == "" || path == "" {
			return nil, nil, false, fmt.Errorf("ERR_UNSUPPORTED: invalid columns entry %q", item)
		}
		if _, dup := colNames[name]; dup {
			return nil, nil, false, fmt.Errorf("ERR_UNSUPPORTED: duplicate column entry %q", name)
		}
		colNames[name] = struct{}{}
		nullable := !explicitNotNull
		if pgCol, ok := colByName[path]; ok {
			nullable = !pgCol.NotNull
		}
		vectorDims := 0
		var owner collections.TypedStorageFieldOwner
		switch vt {
		case collections.ColumnStoreValueBool,
			collections.ColumnStoreValueInt64,
			collections.ColumnStoreValueFloat32,
			collections.ColumnStoreValueDouble,
			collections.ColumnStoreValueString:
			owner = collections.TypedStorageOwnerColumnPart
		case collections.ColumnStoreValueFloat32Vector:
			if spec.VectorCol == "" || path != spec.VectorCol || spec.VectorDim == 0 {
				return nil, nil, false, fmt.Errorf("ERR_UNSUPPORTED: float4[] column %q cannot be projected into typed column store without matching vector_col and vector_dim", name)
			}
			vectorDims = int(spec.VectorDim)
			if !nullable {
				owner = collections.TypedStorageOwnerColumnPart
			}
		}
		cols = append(cols, collections.ColumnStoreColumn{
			Name:       name,
			Path:       path,
			Owner:      owner,
			ValueType:  vt,
			VectorDims: vectorDims,
			Nullable:   nullable,
			Dictionary: vt == collections.ColumnStoreValueString,
		})
	}
	var sortKeys []collections.ColumnSortKey
	if strings.TrimSpace(spec.SortKeyOpt) != "" {
		for _, raw := range strings.Split(spec.SortKeyOpt, ",") {
			item := strings.TrimSpace(raw)
			if item == "" {
				continue
			}
			colName := item
			dir := collections.ColumnSortAscending
			if colon := strings.IndexByte(item, ':'); colon >= 0 {
				colName = strings.TrimSpace(item[:colon])
				d := strings.ToLower(strings.TrimSpace(item[colon+1:]))
				switch d {
				case "", "asc":
					dir = collections.ColumnSortAscending
				case "desc":
					dir = collections.ColumnSortDescending
				default:
					return nil, nil, false, fmt.Errorf("ERR_UNSUPPORTED: invalid sort_key direction %q", d)
				}
			} else if sp := strings.Fields(item); len(sp) == 2 {
				colName = sp[0]
				switch strings.ToLower(sp[1]) {
				case "asc":
					dir = collections.ColumnSortAscending
				case "desc":
					dir = collections.ColumnSortDescending
				default:
					return nil, nil, false, fmt.Errorf("ERR_UNSUPPORTED: invalid sort_key direction %q", sp[1])
				}
			}
			colName = strings.ReplaceAll(colName, ".", "_")
			if _, ok := colNames[colName]; !ok {
				return nil, nil, false, fmt.Errorf("ERR_UNSUPPORTED: sort_key column %q must be declared in columns", colName)
			}
			sortKeys = append(sortKeys, collections.ColumnSortKey{
				Column:    colName,
				Direction: dir,
			})
		}
	}
	if len(sortKeys) > 0 {
		const maxTypedPartSortCols = 8
		sortDirByCol := make(map[string]collections.ColumnSortDirection, len(sortKeys))
		for _, sk := range sortKeys {
			sortDirByCol[sk.Column] = sk.Direction
		}
		for i := range cols {
			if cols[i].Owner != collections.TypedStorageOwnerColumnPart {
				continue
			}
			dir, isSK := sortDirByCol[cols[i].Name]
			if !isSK {
				continue
			}
			typeSupported := cols[i].ValueType == collections.ColumnStoreValueBool ||
				cols[i].ValueType == collections.ColumnStoreValueInt64 ||
				cols[i].ValueType == collections.ColumnStoreValueString
			if len(sortKeys) > maxTypedPartSortCols || cols[i].Nullable || dir == collections.ColumnSortDescending || !typeSupported {
				cols[i].Owner = ""
			}
		}
	}
	return cols, sortKeys, hasNestedPath, nil
}

func parseIndexesOpt(spec fdwTableSpec) ([]collections.IndexDefinition, error) {
	if strings.TrimSpace(spec.IndexesOpt) == "" {
		return nil, nil
	}
	colByName := make(map[string]fdwColumnSpec, len(spec.Columns))
	for _, c := range spec.Columns {
		colByName[c.Name] = c
	}
	var out []collections.IndexDefinition
	seen := make(map[string]struct{})
	for _, raw := range strings.Split(spec.IndexesOpt, ",") {
		item := strings.TrimSpace(raw)
		if item == "" {
			continue
		}
		field := item
		var vt collections.IndexValueType
		if colon := strings.IndexByte(item, ':'); colon >= 0 {
			field = strings.TrimSpace(item[:colon])
			tname := strings.ToLower(strings.TrimSpace(item[colon+1:]))
			switch tname {
			case "int64", "bigint", "int8", "int", "int4":
				vt = collections.IndexValueInt64
			case "double", "float8", "float64":
				vt = collections.IndexValueDouble
			case "bool", "boolean":
				vt = collections.IndexValueBool
			case "string", "text":
				vt = collections.IndexValueString
			case "bson", "any", "ordered":
				vt = collections.IndexValueBSONOrderedV2
			default:
				return nil, fmt.Errorf("ERR_UNSUPPORTED: unsupported index value type %q", tname)
			}
		} else if pgCol, ok := colByName[field]; ok {
			switch pgCol.Type {
			case colTypeInt8, colTypeInt4:
				vt = collections.IndexValueInt64
			case colTypeFloat8:
				vt = collections.IndexValueDouble
			case colTypeBool:
				vt = collections.IndexValueBool
			case colTypeText:
				vt = collections.IndexValueString
			default:
				return nil, fmt.Errorf("ERR_UNSUPPORTED: column %q cannot be indexed directly", field)
			}
		} else if strings.ContainsRune(field, '.') {
			vt = collections.IndexValueBSONOrderedV2
		} else {
			return nil, fmt.Errorf("ERR_UNSUPPORTED: index field %q not found in foreign table", field)
		}
		idxName := "idx_" + strings.ReplaceAll(field, ".", "_")
		if _, dup := seen[idxName]; dup {
			continue
		}
		seen[idxName] = struct{}{}
		out = append(out, collections.IndexDefinition{
			Name:      idxName,
			Field:     field,
			ValueType: vt,
		})
	}
	return out, nil
}

func (o *fdwOwner) openOrCreateCollection(spec fdwTableSpec, noCreate bool) (*collEntry, bool, error) {
	spec, err := normalizeTableSpec(spec)
	if err != nil {
		return nil, false, err
	}
	o.colMu.Lock()
	defer o.colMu.Unlock()

	if noCreate && o.colMgr == nil {
		if o.dir == "" {
			return nil, false, errors.New("ERR_UNSUPPORTED: collection engines require a persistent owner directory")
		}
		if _, statErr := os.Stat(filepath.Join(o.dir, "collections")); errors.Is(statErr, os.ErrNotExist) {
			return nil, false, nil
		}
	}
	if err := o.ensureCollectionsLocked(); err != nil {
		return nil, false, err
	}

	if existing, ok := o.colHandles[spec.Store]; ok {
		if !specsEqual(existing.spec, spec) {
			return nil, false, fmt.Errorf("ERR_SCHEMA_DRIFT: collection %q schema/options do not match persisted table definition", spec.Store)
		}
		return existing, true, nil
	}

	eng, err := wireEngineToCollectionEngine(spec.Engine)
	if err != nil {
		return nil, false, err
	}

	schemaKey := []byte(collSchemaKeyPrefix + spec.Store)
	col, openErr := o.colMgr.OpenCollection(spec.Store)
	if openErr == nil {
		meta := col.Meta()
		if meta.Options.Engine != eng {
			return nil, false, fmt.Errorf("ERR_SCHEMA_DRIFT: collection %q has persisted engine %q, table requested %q", spec.Store, meta.Options.Engine, eng)
		}
		rawSpec, getErr := o.db.Get(schemaKey)
		if getErr == nil && len(rawSpec) > 0 {
			var persisted fdwTableSpec
			if jerr := json.Unmarshal(rawSpec, &persisted); jerr != nil {
				return nil, false, fmt.Errorf("ERR_SCHEMA_DRIFT: corrupt persisted schema for %q: %w", spec.Store, jerr)
			}
			if normPersisted, nerr := normalizeTableSpec(persisted); nerr == nil {
				persisted = normPersisted
			}
			if !specsEqual(persisted, spec) {
				return nil, false, fmt.Errorf("ERR_SCHEMA_DRIFT: collection %q persisted PG table schema does not match current foreign table definition", spec.Store)
			}
		} else if meta.Options.RowSchema != nil {
			// Verify RowSchema directly if persisted FDW record is absent.
			if len(meta.Options.RowSchema.Columns) != len(spec.Columns) {
				return nil, false, fmt.Errorf("ERR_SCHEMA_DRIFT: collection %q row_schema column count mismatch", spec.Store)
			}
			for i, rc := range meta.Options.RowSchema.Columns {
				wantType, terr := pgTypeToRowColType(spec.Columns[i].Type)
				if terr != nil || rc.Name != spec.Columns[i].Name || rc.Type != wantType {
					return nil, false, fmt.Errorf("ERR_SCHEMA_DRIFT: collection %q column %d mismatch", spec.Store, i)
				}
			}
		}
		entry := o.buildCollEntryLocked(spec, col, eng)
		o.colHandles[spec.Store] = entry
		return entry, true, nil
	}
	if !errors.Is(openErr, collections.ErrCollectionNotFound) {
		return nil, false, openErr
	}
	if noCreate {
		return nil, false, nil
	}

	// Create new collection via E1/E2 presets.
	docFmt, _, err := parseDocFormatOpt(spec.DocFormat)
	if err != nil {
		return nil, false, err
	}
	colDefs, sortKeys, hasNestedColPath, err := parseColumnsAndSortKey(spec)
	if err != nil {
		return nil, false, err
	}
	if (eng == collections.EngineVector || eng == collections.EngineHybrid) && spec.VectorCol != "" {
		hasVecCol := false
		for _, c := range colDefs {
			if c.Path == spec.VectorCol || c.Name == spec.VectorCol {
				hasVecCol = true
				break
			}
		}
		if !hasVecCol {
			var vecCol fdwColumnSpec
			for _, c := range spec.Columns {
				if c.Name == spec.VectorCol {
					vecCol = c
					break
				}
			}
			nullable := !vecCol.NotNull
			var owner collections.TypedStorageFieldOwner
			if !nullable {
				owner = collections.TypedStorageOwnerColumnPart
			}
			colDefs = append(colDefs, collections.ColumnStoreColumn{
				Name:       spec.VectorCol,
				Path:       spec.VectorCol,
				Owner:      owner,
				ValueType:  collections.ColumnStoreValueFloat32Vector,
				VectorDims: int(spec.VectorDim),
				Nullable:   nullable,
			})
		}
	}
	indexes, err := parseIndexesOpt(spec)
	if err != nil {
		return nil, false, err
	}
	vecRep, _, repErr := parseVectorRepresentationOpt(spec.VectorRepresentation)
	if repErr != nil {
		return nil, false, repErr
	}
	if vecRep == collections.VectorIndexRepresentationCosineNormalizedF32V1 {
		for _, idx := range indexes {
			if idx.ValueType != collections.IndexValueString || idx.MultiKey || len(idx.Components) != 0 {
				return nil, false, fmt.Errorf("ERR_UNSUPPORTED: vector_representation cosine_normalized_f32_v1 only supports single-field non-null string scalar indexes, got %q", idx.Name)
			}
			found := false
			for _, c := range colDefs {
				if c.Path == idx.Field || c.Name == idx.Field {
					found = true
					break
				}
			}
			if !found {
				colDefs = append(colDefs, collections.ColumnStoreColumn{
					Name:      idx.Field,
					Path:      idx.Field,
					Owner:     collections.TypedStorageOwnerRowAsset,
					ValueType: collections.ColumnStoreValueString,
					Nullable:  false,
				})
			}
		}
	}

	var rowSchema *collections.RowSchema
	wantRowSchema := eng == collections.EngineRow ||
		(eng == collections.EngineHybrid && !hasNestedColPath && (docFmt == collections.DocumentFormatDefault || docFmt == collections.DocumentFormatTemplateV1))
	if wantRowSchema {
		if eng == collections.EngineRow && docFmt != collections.DocumentFormatDefault && docFmt != collections.DocumentFormatTemplateV1 {
			return nil, false, fmt.Errorf("ERR_UNSUPPORTED: engine='row' with strict RowSchema requires document_format template-v1, got %q", docFmt)
		}
		rc := make([]collections.RowColumnDef, len(spec.Columns))
		for i, c := range spec.Columns {
			rt, rerr := pgTypeToRowColType(c.Type)
			if rerr != nil {
				return nil, false, rerr
			}
			isPK := uint16(i) == spec.PKIdx
			rc[i] = collections.RowColumnDef{
				Name:       c.Name,
				Type:       rt,
				Nullable:   !c.NotNull && !isPK,
				PrimaryKey: isPK,
			}
		}
		rowSchema = &collections.RowSchema{Columns: rc}
	}

	if vecRep == collections.VectorIndexRepresentationCosineNormalizedF32V1 {
		if docFmt == collections.DocumentFormatDefault {
			docFmt = collections.DocumentFormatJSON
		} else if docFmt != collections.DocumentFormatJSON {
			return nil, false, fmt.Errorf("ERR_UNSUPPORTED: vector_representation cosine_normalized_f32_v1 requires document_format '''json''', got %q", docFmt)
		}
	}
	presetCfg := collections.EnginePresetConfig{
		DocumentFormat: docFmt,
		RowSchema:      rowSchema,
		Columns:        colDefs,
		SortKey:        sortKeys,
	}
	useVectorNonCol := false
	if eng == collections.EngineColumn {
		presetCfg.RetainedPayload = collections.ColumnRetainedPayloadNonColumn
	} else if eng == collections.EngineVector && len(colDefs) > 0 {
		// Use non-duplicated column-shredded storage (ColumnRetainedPayloadNonColumn)
		// whenever declared scalar indexes do not overlap declared column-store columns.
		// This avoids duplicating large float4[] vectors in the primary row payload while
		// preserving full SELECT emb hydration and secondary-indexed filtered ANN writes.
		overlaps := false
		for _, idx := range indexes {
			for _, c := range colDefs {
				if c.Owner == collections.TypedStorageOwnerRowAsset {
					continue
				}
				if idx.Field == c.Path {
					overlaps = true
					break
				}
				for _, comp := range idx.Components {
					if comp.Field == c.Path {
						overlaps = true
						break
					}
				}
				if overlaps {
					break
				}
			}
			if overlaps {
				break
			}
		}
		if !overlaps {
			presetCfg.RetainedPayload = collections.ColumnRetainedPayloadNonColumn
			useVectorNonCol = true
		}
	}
	collOpts, err := collections.CollectionOptionsForEngine(eng, presetCfg)
	if err != nil {
		return nil, false, fmt.Errorf("ERR_UNSUPPORTED: %w", err)
	}
	if useVectorNonCol && collOpts.ColumnStore != nil {
		if vecRep == collections.VectorIndexRepresentationCosineNormalizedF32V1 {
			collOpts.ColumnStore.RetainedPayloadEncoding = collections.ColumnRetainedPayloadEncodingJSON
		} else if collOpts.DocumentFormat == collections.DocumentFormatTemplateV1 {
			collOpts.ColumnStore.RetainedPayloadEncoding = collections.ColumnRetainedPayloadEncodingTemplateV1
		} else {
			collOpts.ColumnStore.RetainedPayloadEncoding = collections.ColumnRetainedPayloadEncodingJSON
		}
	}

	var vecIndexes []collections.VectorIndexDefinition
	if spec.VectorCol != "" {
		metric, _, merr := parseVectorMetricOpt(spec.VectorMetric)
		if merr != nil {
			return nil, false, merr
		}
		qDefs, _, qerr := parseVectorQuantOpt(spec.VectorQuant)
		if qerr != nil {
			return nil, false, qerr
		}
		vecIndexes = []collections.VectorIndexDefinition{
			{
				Name:             "vec_" + spec.VectorCol,
				Field:            spec.VectorCol,
				Metric:           metric,
				Dimensions:       int(spec.VectorDim),
				M:                int(spec.VectorM),
				EfConstruction:   int(spec.VectorEfConstruction),
				Representation:   vecRep,
				QuantizedIndexes: qDefs,
			},
		}
	}

	if _, err := o.colMgr.CreateCollection(&collections.CollectionMeta{
		Name:          spec.Store,
		Options:       collOpts,
		Indexes:       indexes,
		VectorIndexes: vecIndexes,
	}); err != nil {
		return nil, false, err
	}

	specBytes, err := json.Marshal(spec)
	if err != nil {
		return nil, false, err
	}
	if err := o.db.SetSync(schemaKey, specBytes); err != nil {
		return nil, false, err
	}

	col, err = o.colMgr.OpenCollection(spec.Store)
	if err != nil {
		return nil, false, err
	}
	entry := o.buildCollEntryLocked(spec, col, eng)
	o.colHandles[spec.Store] = entry
	return entry, true, nil
}

func (o *fdwOwner) buildCollEntryLocked(spec fdwTableSpec, col *collections.Collection, eng collections.CollectionEngine) *collEntry {
	ver, ok := o.colVersions[spec.Store]
	if !ok {
		ver = &atomic.Uint64{}
		o.colVersions[spec.Store] = ver
	}
	meta := col.Meta()
	var vecName string
	var vecMetric collections.VectorMetric
	if len(meta.VectorIndexes) > 0 {
		vecName = meta.VectorIndexes[0].Name
		vecMetric = meta.VectorIndexes[0].Metric
	}
	vecColIdx := -1
	vecColDims := 0
	useValidatedFloat32Proj := false
	if eng == collections.EngineVector && spec.VectorCol != "" &&
		meta.Options.DocumentFormat != collections.DocumentFormatTemplateV1 &&
		meta.Options.ColumnStore.Enabled &&
		len(meta.Options.ColumnStore.Columns) == 1 &&
		len(meta.VectorIndexes) == 1 {
		cfg := meta.Options.ColumnStore
		csCol := cfg.Columns[0]
		vIdx := meta.VectorIndexes[0]
		pkOK := int(spec.PKIdx) < len(spec.Columns) &&
			spec.Columns[spec.PKIdx].Name == "id" &&
			(spec.Columns[spec.PKIdx].Type == colTypeInt8 ||
				spec.Columns[spec.PKIdx].Type == colTypeInt4 ||
				spec.Columns[spec.PKIdx].Type == colTypeText)
		retainedOK := pkOK && cfg.RetainedPayload == collections.ColumnRetainedPayloadNonColumn &&
			cfg.RetainedPayloadEncoding == collections.ColumnRetainedPayloadEncodingJSON
		for _, idx := range meta.Indexes {
			if idx.Field == spec.VectorCol {
				retainedOK = false
				break
			}
			for _, comp := range idx.Components {
				if comp.Field == spec.VectorCol {
					retainedOK = false
					break
				}
			}
		}
		if retainedOK &&
			csCol.Name == spec.VectorCol &&
			csCol.Path == spec.VectorCol &&
			csCol.ValueType == collections.ColumnStoreValueFloat32Vector &&
			!csCol.Nullable &&
			csCol.VectorDims > 0 &&
			(vIdx.Strategy == "" || vIdx.Strategy == collections.VectorIndexStrategyColumnGraph) &&
			vIdx.Field == spec.VectorCol &&
			vIdx.Dimensions == csCol.VectorDims &&
			vIdx.Metric == vecMetric {
			for i, c := range spec.Columns {
				if c.Name == spec.VectorCol && c.Type == colTypeFloat4Array {
					vecColIdx = i
					vecColDims = csCol.VectorDims
					useValidatedFloat32Proj = true
					break
				}
			}
		}
	}
	useTypedBatchAdmission := false
	var typedCols []fdwTypedColBinding
	var typedRetainedCols []fdwColumnSpec
	var typedRetainedSpecIdxs []int
	if eng == collections.EngineVector && len(meta.VectorIndexes) == 1 &&
		meta.VectorIndexes[0].Representation == collections.VectorIndexRepresentationCosineNormalizedF32V1 &&
		meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled {
		cfg := meta.Options.ColumnStore
		declaredIdx := make(map[int]struct{}, len(cfg.Columns))
		allBound := len(cfg.Columns) > 0
		for _, csCol := range cfg.Columns {
			found := false
			for i, c := range spec.Columns {
				if c.Name != csCol.Name {
					continue
				}
				if csCol.ValueType == collections.ColumnStoreValueFloat32Vector && c.Type == colTypeFloat4Array {
					typedCols = append(typedCols, fdwTypedColBinding{name: csCol.Name, specIdx: i, isVec: true, dims: csCol.VectorDims})
					declaredIdx[i] = struct{}{}
					found = true
					break
				}
				if csCol.ValueType == collections.ColumnStoreValueString && c.Type == colTypeText {
					typedCols = append(typedCols, fdwTypedColBinding{name: csCol.Name, specIdx: i, isVec: false})
					declaredIdx[i] = struct{}{}
					found = true
					break
				}
			}
			if !found {
				allBound = false
				break
			}
		}
		if allBound {
			for i, c := range spec.Columns {
				if _, isDecl := declaredIdx[i]; isDecl {
					continue
				}
				typedRetainedCols = append(typedRetainedCols, c)
				typedRetainedSpecIdxs = append(typedRetainedSpecIdxs, i)
			}
			useTypedBatchAdmission = true
		}
	}
	return &collEntry{
		spec:                    spec,
		col:                     col,
		engine:                  eng,
		useRowAPI:               meta.Options.RowSchema != nil,
		isTemplateV1:            meta.Options.DocumentFormat == collections.DocumentFormatTemplateV1,
		vectorIndexName:         vecName,
		vectorMetric:            vecMetric,
		useTypedBatchAdmission:  useTypedBatchAdmission,
		typedCols:               typedCols,
		typedRetainedCols:       typedRetainedCols,
		typedRetainedSpecIdxs:   typedRetainedSpecIdxs,
		useValidatedFloat32Proj: useValidatedFloat32Proj,
		vecColIdx:               vecColIdx,
		vecColDims:              vecColDims,
		version:                 ver,
	}
}

// --- Session-scoped Collection State ---

type collCell struct {
	isNull bool
	i64    int64
	i32    int32
	f64    float64
	b      bool
	str    string
	raw    []byte
	vec    []float32
}

type stagedMutOp struct {
	op          byte
	oldPK       []byte
	newPK       []byte
	changedMask uint64
	cells       []collCell
}

type stagedCollectionTxn struct {
	entry     *collEntry
	ops       []stagedMutOp
	stagedPKs map[string]struct{}
}

type pinnedReadEntry struct {
	entry         *collEntry
	view          *collections.CollectionReadView
	pinnedVersion uint64
}

type collStreamMode uint8

const (
	collStreamNone collStreamMode = iota
	collStreamFullScan
	collStreamPKRange
	collStreamDocIDs
	collStreamMultiGet
)

type collCursor struct {
	id       uint64
	rows     [][]collCell
	outTypes []byte
	pos      int
	active   bool

	// Incremental streaming fields for full scans, PK ranges, and indexed scans.
	stream         bool
	streamMode     collStreamMode
	entry          *collEntry
	projCols       []uint16
	afterID        []byte
	nextStartID    []byte
	endID          []byte
	docIDs         [][]byte
	docIDPos       int
	docBuf         []byte
	pkCursor       *collections.PrimaryKeyRangeCursor
	pendingDoc     []byte
	hasPendingDoc  bool
	readView       *collections.CollectionReadView
	proj           *collections.RowFieldProjector
	projVals       []collections.ProjectedScalar
	limitRemaining int64 // < 0 means unlimited
	pinnedVersion  uint64
	projMask       uint64
	explicit       bool
	streamDone     bool
}

func (cur *collCursor) close() {
	if cur == nil {
		return
	}
	if cur.pkCursor != nil {
		_ = cur.pkCursor.Close()
		cur.pkCursor = nil
	}
	if cur.readView != nil {
		_ = cur.readView.Close()
		cur.readView = nil
	}
	if cur.proj != nil {
		_ = cur.proj.Close()
		cur.proj = nil
	}
	cur.rows = nil
	cur.docIDs = nil
	cur.docBuf = nil
	cur.pendingDoc = nil
	cur.hasPendingDoc = false
	cur.active = false
}

type collSession struct {
	owner         *fdwOwner
	handles       map[uint32]*collEntry
	handleByStore map[string]uint32
	nextHandle    uint32

	explicitTxn  bool
	staged       map[string]*stagedCollectionTxn
	stagedBytes  int64
	pinnedReads  map[string]*pinnedReadEntry
	readVersions map[string]uint64

	cursors    map[uint64]*collCursor
	nextCursor uint64

	allowDocMatCache bool
	docMat           *cachedDocMaterializer

	rowValScratch   []collections.RowValue
	cellScratch     []collCell
	projCellScratch []collCell
	typeScratch     []byte
}

const docMatCacheTTL = 2 * time.Second

type cachedDocMaterializer struct {
	entry     *collEntry
	ver       uint64
	createdAt time.Time
	mat       *collections.StoredDocumentJSONMaterializer
}

func newCollSession(owner *fdwOwner) *collSession {
	return &collSession{
		owner:            owner,
		handles:          make(map[uint32]*collEntry),
		handleByStore:    make(map[string]uint32),
		staged:           make(map[string]*stagedCollectionTxn),
		pinnedReads:      make(map[string]*pinnedReadEntry),
		cursors:          make(map[uint64]*collCursor),
		allowDocMatCache: true,
	}
}

func (cs *collSession) closeAllCursors() {
	for _, cur := range cs.cursors {
		cur.close()
	}
	clear(cs.cursors)
}

func (cs *collSession) closeAllPinnedReads() {
	for k, pr := range cs.pinnedReads {
		if pr.view != nil {
			_ = pr.view.Close()
		}
		delete(cs.pinnedReads, k)
	}
	cs.closeAllDocMats()
}

func (cs *collSession) hasDocMat() bool {
	return cs != nil && cs.docMat != nil && cs.docMat.mat != nil
}

func (cs *collSession) closeAllDocMats() {
	if cs.docMat != nil {
		if cs.docMat.mat != nil {
			_ = cs.docMat.mat.Close()
		}
		cs.docMat = nil
	}
}

func (cs *collSession) clearStaged() {
	for _, st := range cs.staged {
		clear(st.stagedPKs)
	}
	clear(cs.staged)
	cs.stagedBytes = 0
	cs.explicitTxn = false
}

func (cs *collSession) clearReadVersions() {
	cs.readVersions = nil
}

// recordReadVersionLocked records the collection version observed by this
// session for store while the caller holds entry.mu.RLock(). If the same
// transaction already observed a different version for store, it fails closed
// with ERR_CONFLICT.
func (cs *collSession) recordReadVersionLocked(store string, ver uint64) error {
	if cs.readVersions == nil {
		cs.readVersions = make(map[string]uint64)
	}
	if prev, ok := cs.readVersions[store]; ok {
		if prev != ver {
			return fmt.Errorf("ERR_CONFLICT: concurrent write on %q invalidated read version (%d != %d)", store, ver, prev)
		}
		return nil
	}
	cs.readVersions[store] = ver
	return nil
}

func (cs *collSession) abort() {
	cs.closeAllCursors()
	cs.closeAllPinnedReads()
	cs.clearStaged()
	cs.clearReadVersions()
}

func (cs *collSession) hasStagedWrites(store string) bool {
	st, ok := cs.staged[store]
	return ok && len(st.ops) > 0
}

func (cs *collSession) hasStagedWriteForPK(store string, pk []byte) bool {
	st, ok := cs.staged[store]
	if !ok || len(st.stagedPKs) == 0 {
		return false
	}
	_, exists := st.stagedPKs[string(pk)]
	return exists
}

func (cs *collSession) hasAnyStagedWrites() bool {
	for _, st := range cs.staged {
		if len(st.ops) > 0 {
			return true
		}
	}
	return false
}

// ensurePinnedReadLocked opens (or returns) a pinned CollectionReadView while
// the caller holds entry.mu.RLock() so no concurrent writer can be mid-apply
// or mid-rollback when the snapshot and version are captured.
func (cs *collSession) ensurePinnedReadLocked(entry *collEntry) (*pinnedReadEntry, error) {
	if pr, ok := cs.pinnedReads[entry.spec.Store]; ok {
		return pr, nil
	}
	ver := entry.version.Load()
	view, err := entry.col.OpenCollectionReadView()
	if err != nil {
		return nil, err
	}
	pr := &pinnedReadEntry{
		entry:         entry,
		view:          view,
		pinnedVersion: ver,
	}
	cs.pinnedReads[entry.spec.Store] = pr
	return pr, nil
}

func (cs *collSession) ensurePinnedRead(entry *collEntry) (*pinnedReadEntry, error) {
	if pr, ok := cs.pinnedReads[entry.spec.Store]; ok {
		return pr, nil
	}
	entry.mu.RLock()
	defer entry.mu.RUnlock()
	return cs.ensurePinnedReadLocked(entry)
}

// --- Binary Wire Helpers ---

func readU16Str(p []byte) (string, []byte, error) {
	if len(p) < 2 {
		return "", nil, errBadRequest
	}
	n := int(le.Uint16(p[:2]))
	p = p[2:]
	if len(p) < n {
		return "", nil, errBadRequest
	}
	return string(p[:n]), p[n:], nil
}

func readU32Bytes(p []byte) ([]byte, []byte, error) {
	if len(p) < 4 {
		return nil, nil, errBadRequest
	}
	nU32 := le.Uint32(p[:4])
	p = p[4:]
	if uint64(nU32) > uint64(len(p)) {
		return nil, nil, errBadRequest
	}
	n := int(nU32)
	return p[:n], p[n:], nil
}

func encodePKBytes(typ byte, c collCell) ([]byte, error) {
	if c.isNull {
		return nil, errors.New("ERR_NOT_NULL: primary key column cannot be NULL")
	}
	switch typ {
	case colTypeInt8:
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], uint64(c.i64)^(1<<63))
		out := make([]byte, 16)
		hex.Encode(out, raw[:])
		return out, nil
	case colTypeInt4:
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], uint64(int64(c.i32))^(1<<63))
		out := make([]byte, 16)
		hex.Encode(out, raw[:])
		return out, nil
	case colTypeText:
		if len(c.str) == 0 {
			return nil, errEmptyTextPK
		}
		return []byte(c.str), nil
	default:
		return nil, fmt.Errorf("ERR_UNSUPPORTED: unsupported primary key type %d", typ)
	}
}

func decodePKBytes(typ byte, pk []byte) (collCell, error) {
	switch typ {
	case colTypeInt8:
		if len(pk) != 16 {
			return collCell{}, fmt.Errorf("invalid int8 pk length %d", len(pk))
		}
		var raw [8]byte
		if _, err := hex.Decode(raw[:], pk); err != nil {
			return collCell{}, err
		}
		return collCell{i64: int64(binary.BigEndian.Uint64(raw[:]) ^ (1 << 63))}, nil
	case colTypeInt4:
		if len(pk) != 16 {
			return collCell{}, fmt.Errorf("invalid int4 pk length %d", len(pk))
		}
		var raw [8]byte
		if _, err := hex.Decode(raw[:], pk); err != nil {
			return collCell{}, err
		}
		v64 := int64(binary.BigEndian.Uint64(raw[:]) ^ (1 << 63))
		if v64 < math.MinInt32 || v64 > math.MaxInt32 {
			return collCell{}, fmt.Errorf("int4 pk out of range: %d", v64)
		}
		return collCell{i32: int32(v64)}, nil
	case colTypeText:
		return collCell{str: string(pk)}, nil
	default:
		return collCell{}, fmt.Errorf("ERR_UNSUPPORTED: unsupported primary key type %d", typ)
	}
}

func readPKWire(p []byte, pkType byte) ([]byte, []byte, error) {
	switch pkType {
	case colTypeInt8:
		if len(p) < 8 {
			return nil, nil, errBadRequest
		}
		v := int64(le.Uint64(p[:8]))
		pk, err := encodePKBytes(colTypeInt8, collCell{i64: v})
		return pk, p[8:], err
	case colTypeInt4:
		if len(p) < 8 {
			return nil, nil, errBadRequest
		}
		v64 := int64(le.Uint64(p[:8]))
		if v64 < math.MinInt32 || v64 > math.MaxInt32 {
			return nil, p[8:], errPKOutOfRange
		}
		pk, err := encodePKBytes(colTypeInt4, collCell{i32: int32(v64)})
		return pk, p[8:], err
	case colTypeText:
		b, rest, err := readU32Bytes(p)
		if err != nil {
			return nil, nil, err
		}
		pk, err := encodePKBytes(colTypeText, collCell{str: string(b)})
		return pk, rest, err
	default:
		return nil, nil, errBadRequest
	}
}

func decodeWireRow(p []byte, spec fdwTableSpec) ([]collCell, []byte, int64, error) {
	cols := spec.Columns
	nCols := len(cols)
	bmLen := (nCols + 7) / 8
	if len(p) < bmLen {
		return nil, nil, 0, errBadRequest
	}
	bm := p[:bmLen]
	p = p[bmLen:]
	cells := make([]collCell, nCols)
	var approxBytes int64 = int64(nCols) * 32
	for i, c := range cols {
		if (bm[i/8]>>uint(i%8))&1 != 0 {
			if c.NotNull {
				return nil, nil, 0, fmt.Errorf("ERR_NOT_NULL: column %q cannot be NULL", c.Name)
			}
			cells[i].isNull = true
			continue
		}
		switch c.Type {
		case colTypeInt8:
			if len(p) < 8 {
				return nil, nil, 0, errBadRequest
			}
			cells[i].i64 = int64(le.Uint64(p[:8]))
			p = p[8:]
		case colTypeInt4:
			if len(p) < 4 {
				return nil, nil, 0, errBadRequest
			}
			cells[i].i32 = int32(le.Uint32(p[:4]))
			p = p[4:]
		case colTypeFloat8:
			if len(p) < 8 {
				return nil, nil, 0, errBadRequest
			}
			cells[i].f64 = math.Float64frombits(le.Uint64(p[:8]))
			p = p[8:]
		case colTypeBool:
			if len(p) < 1 {
				return nil, nil, 0, errBadRequest
			}
			cells[i].b = p[0] != 0
			p = p[1:]
		case colTypeText, colTypeJSONB:
			b, rest, err := readU32Bytes(p)
			if err != nil {
				return nil, nil, 0, err
			}
			cells[i].str = string(b)
			approxBytes += int64(len(b))
			p = rest
		case colTypeBytea:
			b, rest, err := readU32Bytes(p)
			if err != nil {
				return nil, nil, 0, err
			}
			owned := make([]byte, len(b))
			copy(owned, b)
			cells[i].raw = owned
			approxBytes += int64(len(b))
			p = rest
		case colTypeFloat4Array:
			if len(p) < 4 {
				return nil, nil, 0, errBadRequest
			}
			dimU32 := le.Uint32(p[:4])
			p = p[4:]
			if dimU32 > collMaxFloat4Elems {
				return nil, nil, 0, fmt.Errorf("ERR_QUERY_LIMIT: float4[] column %q exceeds maximum length %d (got %d)", c.Name, collMaxFloat4Elems, dimU32)
			}
			if uint64(dimU32)*4 > uint64(len(p)) {
				return nil, nil, 0, errBadRequest
			}
			if spec.VectorCol != "" && c.Name == spec.VectorCol && dimU32 != spec.VectorDim {
				return nil, nil, 0, fmt.Errorf("ERR_UNSUPPORTED: vector column %q dimension %d != expected %d", c.Name, dimU32, spec.VectorDim)
			}
			dim := int(dimU32)
			v := make([]float32, dim)
			for k := 0; k < dim; k++ {
				v[k] = math.Float32frombits(le.Uint32(p[:4]))
				p = p[4:]
			}
			cells[i].vec = v
			approxBytes += int64(dim) * 4
		default:
			return nil, nil, 0, errBadRequest
		}
	}
	return cells, p, approxBytes, nil
}

func appendEncodedWireRow(out []byte, types []byte, cells []collCell) []byte {
	n := len(types)
	bmLen := (n + 7) / 8
	bmStart := len(out)
	for i := 0; i < bmLen; i++ {
		out = append(out, 0)
	}
	for i, typ := range types {
		c := cells[i]
		if c.isNull {
			out[bmStart+i/8] |= 1 << uint(i%8)
			continue
		}
		switch typ {
		case colTypeInt8:
			out = le.AppendUint64(out, uint64(c.i64))
		case colTypeInt4:
			out = le.AppendUint32(out, uint32(c.i32))
		case colTypeFloat8:
			out = le.AppendUint64(out, math.Float64bits(c.f64))
		case colTypeBool:
			if c.b {
				out = append(out, 1)
			} else {
				out = append(out, 0)
			}
		case colTypeText, colTypeJSONB, colTypeNumericText:
			out = le.AppendUint32(out, uint32(len(c.str)))
			out = append(out, c.str...)
		case colTypeBytea:
			out = le.AppendUint32(out, uint32(len(c.raw)))
			out = append(out, c.raw...)
		case colTypeFloat4Array:
			out = le.AppendUint32(out, uint32(len(c.vec)))
			for _, f := range c.vec {
				out = le.AppendUint32(out, math.Float32bits(f))
			}
		}
	}
	return out
}

func canStreamProjectTypes(types []byte) bool {
	for _, typ := range types {
		switch typ {
		case colTypeInt8, colTypeInt4, colTypeFloat8, colTypeBool, colTypeText, colTypeBytea:
		default:
			return false
		}
	}
	return true
}

func appendProjectedWireRow(out []byte, types []byte, vals []collections.ProjectedScalar) ([]byte, bool) {
	n := len(types)
	bmLen := (n + 7) / 8
	bmStart := len(out)
	for i := 0; i < bmLen; i++ {
		out = append(out, 0)
	}
	for i, typ := range types {
		v := vals[i]
		if v.Kind == collections.ProjectedScalarNull || v.Kind == collections.ProjectedScalarMissing {
			out[bmStart+i/8] |= 1 << uint(i%8)
			continue
		}
		switch typ {
		case colTypeInt8:
			var iv int64
			switch v.Kind {
			case collections.ProjectedScalarInt64:
				iv = v.Int64
			case collections.ProjectedScalarUint64:
				iv = int64(v.Uint64)
			default:
				return out[:bmStart], false
			}
			out = le.AppendUint64(out, uint64(iv))
		case colTypeInt4:
			var iv int64
			switch v.Kind {
			case collections.ProjectedScalarInt64:
				iv = v.Int64
			case collections.ProjectedScalarUint64:
				iv = int64(v.Uint64)
			default:
				return out[:bmStart], false
			}
			out = le.AppendUint32(out, uint32(int32(iv)))
		case colTypeFloat8:
			var fv float64
			switch v.Kind {
			case collections.ProjectedScalarFloat64:
				fv = v.Float64
			case collections.ProjectedScalarInt64:
				fv = float64(v.Int64)
			case collections.ProjectedScalarUint64:
				fv = float64(v.Uint64)
			default:
				return out[:bmStart], false
			}
			out = le.AppendUint64(out, math.Float64bits(fv))
		case colTypeBool:
			if v.Kind != collections.ProjectedScalarBool {
				return out[:bmStart], false
			}
			if v.Bool {
				out = append(out, 1)
			} else {
				out = append(out, 0)
			}
		case colTypeText:
			if v.Kind != collections.ProjectedScalarString && v.Kind != collections.ProjectedScalarBytes {
				return out[:bmStart], false
			}
			out = le.AppendUint32(out, uint32(len(v.Bytes)))
			out = append(out, v.Bytes...)
		case colTypeBytea:
			if v.Kind != collections.ProjectedScalarBytes && v.Kind != collections.ProjectedScalarString {
				return out[:bmStart], false
			}
			out = le.AppendUint32(out, uint32(len(v.Bytes)))
			out = append(out, v.Bytes...)
		default:
			return out[:bmStart], false
		}
	}
	return out, true
}

func computeIntPKRangeBounds(preds []struct {
	op  byte
	i64 int64
}) (startID, endID []byte, empty bool) {
	var lo int64 = math.MinInt64
	var hi int64 = math.MaxInt64
	hasLo := false
	hasHi := false
	for _, pr := range preds {
		switch pr.op {
		case collPredEq:
			if !hasLo || pr.i64 > lo {
				lo = pr.i64
				hasLo = true
			}
			if !hasHi || pr.i64 < hi {
				hi = pr.i64
				hasHi = true
			}
		case collPredGte:
			if !hasLo || pr.i64 > lo {
				lo = pr.i64
				hasLo = true
			}
		case collPredGt:
			if pr.i64 == math.MaxInt64 {
				return nil, nil, true
			}
			v := pr.i64 + 1
			if !hasLo || v > lo {
				lo = v
				hasLo = true
			}
		case collPredLte:
			if !hasHi || pr.i64 < hi {
				hi = pr.i64
				hasHi = true
			}
		case collPredLt:
			if pr.i64 == math.MinInt64 {
				return nil, nil, true
			}
			v := pr.i64 - 1
			if !hasHi || v < hi {
				hi = v
				hasHi = true
			}
		}
	}
	if hasLo && hasHi && lo > hi {
		return nil, nil, true
	}
	if hasLo {
		startID, _ = encodePKBytes(colTypeInt8, collCell{i64: lo})
	}
	if hasHi && hi < math.MaxInt64 {
		endID, _ = encodePKBytes(colTypeInt8, collCell{i64: hi + 1})
	}
	return startID, endID, false
}

// --- RowValue & JSON Conversion ---

func isPGFDWJSONBNullSentinelBytes(raw []byte) bool {
	trimmed := bytes.TrimSpace(raw)
	if bytes.Equal(trimmed, pgfdwJSONBNullSentinelJSON) {
		return true
	}
	if len(trimmed) < 2 || trimmed[0] != '"' || !bytes.Contains(trimmed, []byte("pgfdw_jsonb_null")) {
		return false
	}
	var str string
	if err := json.Unmarshal(trimmed, &str); err != nil {
		return false
	}
	return str == pgfdwJSONBNullSentinelStr
}

func isPGFDWJSONBNullSentinelQueryVal(v query.Value) bool {
	return v.Kind == query.KindString && string(v.Bytes) == pgfdwJSONBNullSentinelStr
}

func cellToRowValue(col fdwColumnSpec, c collCell) collections.RowValue {
	if c.isNull {
		return collections.RowNull()
	}
	switch col.Type {
	case colTypeInt8:
		return collections.RowInt64(c.i64)
	case colTypeInt4:
		return collections.RowInt64(int64(c.i32))
	case colTypeFloat8:
		return collections.RowFloat64(c.f64)
	case colTypeBool:
		return collections.RowBool(c.b)
	case colTypeText:
		return collections.RowString(c.str)
	case colTypeBytea:
		return collections.RowBytes(c.raw)
	case colTypeJSONB:
		trimmed := strings.TrimSpace(c.str)
		if trimmed == "" || trimmed == "null" {
			return collections.RowJSON(pgfdwJSONBNullSentinelJSON)
		}
		return collections.RowJSON([]byte(trimmed))
	case colTypeFloat4Array:
		return collections.RowFloat32Vector(c.vec)
	default:
		return collections.RowNull()
	}
}

func rowValueToCell(col fdwColumnSpec, v collections.RowValue) collCell {
	if v.IsNull {
		return collCell{isNull: true}
	}
	switch col.Type {
	case colTypeInt8:
		return collCell{i64: v.Int64}
	case colTypeInt4:
		return collCell{i32: int32(v.Int64)}
	case colTypeFloat8:
		return collCell{f64: v.Float64}
	case colTypeBool:
		return collCell{b: v.Bool}
	case colTypeText:
		return collCell{str: v.String}
	case colTypeBytea:
		return collCell{raw: v.Bytes}
	case colTypeJSONB:
		var raw []byte
		if len(v.Bytes) > 0 {
			raw = v.Bytes
		} else {
			raw = []byte(v.String)
		}
		if isPGFDWJSONBNullSentinelBytes(raw) {
			return collCell{str: "null"}
		}
		return collCell{str: string(raw)}
	case colTypeFloat4Array:
		return collCell{vec: v.Float32Vector}
	default:
		return collCell{isNull: true}
	}
}

func encodeCellsToJSON(cols []fdwColumnSpec, cells []collCell) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	wrote := false
	for i, col := range cols {
		c := cells[i]
		if c.isNull && col.Type == colTypeJSONB {
			// Omit SQL NULL JSONB columns so key absence (KindMissing) is
			// preserved separately from JSONB 'null'::jsonb (key present with null).
			continue
		}
		if wrote {
			buf.WriteByte(',')
		}
		wrote = true
		keyBytes, _ := json.Marshal(col.Name)
		buf.Write(keyBytes)
		buf.WriteByte(':')
		if c.isNull {
			buf.WriteString("null")
			continue
		}
		switch col.Type {
		case colTypeInt8:
			buf.WriteString(strconv.FormatInt(c.i64, 10))
		case colTypeInt4:
			buf.WriteString(strconv.FormatInt(int64(c.i32), 10))
		case colTypeFloat8:
			if math.IsNaN(c.f64) || math.IsInf(c.f64, 0) {
				return nil, fmt.Errorf("ERR_UNSUPPORTED: NaN/Inf float8 not supported in JSON document column %q", col.Name)
			}
			buf.WriteString(strconv.FormatFloat(c.f64, 'g', -1, 64))
		case colTypeBool:
			if c.b {
				buf.WriteString("true")
			} else {
				buf.WriteString("false")
			}
		case colTypeText:
			sb, _ := json.Marshal(c.str)
			buf.Write(sb)
		case colTypeBytea:
			enc := base64.StdEncoding.EncodeToString(c.raw)
			buf.WriteByte('"')
			buf.WriteString(enc)
			buf.WriteByte('"')
		case colTypeJSONB:
			trimmed := strings.TrimSpace(c.str)
			if trimmed == "" {
				buf.WriteString("null")
			} else {
				buf.WriteString(trimmed)
			}
		case colTypeFloat4Array:
			buf.WriteByte('[')
			for k, f := range c.vec {
				if k > 0 {
					buf.WriteByte(',')
				}
				if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
					return nil, fmt.Errorf("ERR_UNSUPPORTED: NaN/Inf in float4[] column %q", col.Name)
				}
				buf.WriteString(strconv.FormatFloat(float64(f), 'g', -1, 32))
			}
			buf.WriteByte(']')
		}
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

func parseRawJSONInt64(raw []byte) (int64, error) {
	s := string(raw)
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, fmt.Errorf("expected integer, got %s", s)
	}
	return int64(f), nil
}

func decodeJSONRawToJSONBCell(raw json.RawMessage, ok bool, useRowAPI bool) collCell {
	if !ok {
		return collCell{isNull: true}
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		if !useRowAPI {
			return collCell{str: "null"}
		}
		return collCell{isNull: true}
	}
	if useRowAPI && isPGFDWJSONBNullSentinelBytes(trimmed) {
		return collCell{str: "null"}
	}
	return collCell{str: string(trimmed)}
}

func decodeJSONToCells(doc []byte, cols []fdwColumnSpec, useRowAPI bool) ([]collCell, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(doc, &obj); err != nil {
		return nil, fmt.Errorf("decode collection json: %w", err)
	}
	cells := make([]collCell, len(cols))
	for i, col := range cols {
		raw, ok := obj[col.Name]
		if col.Type == colTypeJSONB {
			cells[i] = decodeJSONRawToJSONBCell(raw, ok, useRowAPI)
			continue
		}
		if !ok {
			cells[i].isNull = true
			continue
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			cells[i].isNull = true
			continue
		}
		switch col.Type {
		case colTypeInt8:
			n, err := parseRawJSONInt64(trimmed)
			if err != nil {
				return nil, fmt.Errorf("column %q: %w", col.Name, err)
			}
			cells[i].i64 = n
		case colTypeInt4:
			n, err := parseRawJSONInt64(trimmed)
			if err != nil {
				return nil, fmt.Errorf("column %q: %w", col.Name, err)
			}
			if n < math.MinInt32 || n > math.MaxInt32 {
				return nil, fmt.Errorf("column %q: int4 value %d out of range", col.Name, n)
			}
			cells[i].i32 = int32(n)
		case colTypeFloat8:
			f, err := strconv.ParseFloat(string(trimmed), 64)
			if err != nil {
				return nil, fmt.Errorf("column %q: %w", col.Name, err)
			}
			cells[i].f64 = f
		case colTypeBool:
			if bytes.Equal(trimmed, []byte("true")) {
				cells[i].b = true
			} else if bytes.Equal(trimmed, []byte("false")) {
				cells[i].b = false
			} else {
				return nil, fmt.Errorf("column %q: expected bool", col.Name)
			}
		case colTypeText:
			var s string
			if err := json.Unmarshal(trimmed, &s); err != nil {
				return nil, fmt.Errorf("column %q: expected string", col.Name)
			}
			cells[i].str = s
		case colTypeBytea:
			var s string
			if err := json.Unmarshal(trimmed, &s); err != nil {
				return nil, fmt.Errorf("column %q: expected base64 string for bytea", col.Name)
			}
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				// Fallback to raw bytes if stored as plain string.
				b = []byte(s)
			}
			cells[i].raw = b
		case colTypeFloat4Array:
			var nums []float64
			if err := json.Unmarshal(trimmed, &nums); err != nil {
				return nil, fmt.Errorf("column %q: expected float array", col.Name)
			}
			vec := make([]float32, len(nums))
			for k, f := range nums {
				vec[k] = float32(f)
			}
			cells[i].vec = vec
		}
	}
	return cells, nil
}

func overlayRawJSONBCells(doc []byte, entry *collEntry, projCols []uint16, outTypes []byte, row []collCell) error {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(doc, &obj); err != nil {
		return fmt.Errorf("decode collection json for jsonb columns: %w", err)
	}
	for i, typ := range outTypes {
		if typ != colTypeJSONB {
			continue
		}
		ci := projCols[i]
		if int(ci) >= len(entry.spec.Columns) {
			continue
		}
		col := entry.spec.Columns[ci]
		raw, ok := obj[col.Name]
		row[i] = decodeJSONRawToJSONBCell(raw, ok, entry.useRowAPI)
	}
	return nil
}

func queryValueToCell(typ byte, v query.Value, useRowAPI bool) (collCell, error) {
	if typ == colTypeJSONB {
		if !useRowAPI {
			if v.Kind == query.KindMissing {
				return collCell{isNull: true}, nil
			}
			if v.Kind == query.KindNull {
				return collCell{str: "null"}, nil
			}
		} else {
			if v.IsNullOrMissing() {
				return collCell{isNull: true}, nil
			}
			if isPGFDWJSONBNullSentinelQueryVal(v) {
				return collCell{str: "null"}, nil
			}
		}
		b, err := json.Marshal(query.ValueToAny(v))
		if err != nil {
			return collCell{}, err
		}
		return collCell{str: string(b)}, nil
	}
	if v.IsNullOrMissing() {
		return collCell{isNull: true}, nil
	}
	switch typ {
	case colTypeInt8:
		switch v.Kind {
		case query.KindInt64:
			return collCell{i64: v.I64}, nil
		default:
			return collCell{}, fmt.Errorf("expected exact int64, got %s", v.Kind)
		}
	case colTypeInt4:
		switch v.Kind {
		case query.KindInt64:
			if v.I64 < math.MinInt32 || v.I64 > math.MaxInt32 {
				return collCell{}, fmt.Errorf("int4 value %d out of range", v.I64)
			}
			return collCell{i32: int32(v.I64)}, nil
		default:
			return collCell{}, fmt.Errorf("expected exact int4, got %s", v.Kind)
		}
	case colTypeFloat8:
		if f, ok := v.AsFloat64(); ok {
			return collCell{f64: f}, nil
		}
		return collCell{}, fmt.Errorf("expected float8, got %s", v.Kind)
	case colTypeNumericText:
		switch v.Kind {
		case query.KindInt64:
			return collCell{str: strconv.FormatInt(v.I64, 10)}, nil
		case query.KindUint64:
			return collCell{str: strconv.FormatUint(v.U64, 10)}, nil
		case query.KindFloat64:
			return collCell{str: strconv.FormatFloat(v.F64, 'g', -1, 64)}, nil
		case query.KindString:
			return collCell{str: v.AsString()}, nil
		default:
			return collCell{}, fmt.Errorf("expected numeric, got %s", v.Kind)
		}
	case colTypeBool:
		if v.Kind == query.KindBool {
			return collCell{b: v.Bool}, nil
		}
		return collCell{}, fmt.Errorf("expected bool, got %s", v.Kind)
	case colTypeText:
		switch v.Kind {
		case query.KindString, query.KindBytes:
			return collCell{str: v.AsString()}, nil
		case query.KindInt64:
			return collCell{str: strconv.FormatInt(v.I64, 10)}, nil
		case query.KindFloat64:
			return collCell{str: strconv.FormatFloat(v.F64, 'g', -1, 64)}, nil
		case query.KindBool:
			return collCell{str: strconv.FormatBool(v.Bool)}, nil
		default:
			b, err := json.Marshal(query.ValueToAny(v))
			if err != nil {
				return collCell{}, err
			}
			return collCell{str: string(b)}, nil
		}
	case colTypeBytea:
		switch v.Kind {
		case query.KindBytes:
			return collCell{raw: append([]byte(nil), v.Bytes...)}, nil
		case query.KindString:
			s := v.AsString()
			if b, err := base64.StdEncoding.DecodeString(s); err == nil {
				return collCell{raw: b}, nil
			}
			return collCell{raw: []byte(s)}, nil
		default:
			return collCell{}, fmt.Errorf("expected bytea, got %s", v.Kind)
		}
	case colTypeFloat4Array:
		if v.Kind != query.KindArray {
			return collCell{}, fmt.Errorf("expected float4[] array, got %s", v.Kind)
		}
		vec := make([]float32, len(v.Elems))
		for i, el := range v.Elems {
			f, ok := el.AsFloat64()
			if !ok {
				return collCell{}, fmt.Errorf("expected numeric element at %d, got %s", i, el.Kind)
			}
			vec[i] = float32(f)
		}
		return collCell{vec: vec}, nil
	default:
		return collCell{}, fmt.Errorf("unknown target wire type %d", typ)
	}
}

// --- Collection RPC Dispatch ---

func (s *conn) dispatchCollection(p []byte, out []byte) ([]byte, error) {
	if len(p) < 1 {
		return nil, errBadRequest
	}
	if s.owner == nil {
		return nil, errors.New("ERR_UNSUPPORTED: collection owner not initialized")
	}
	if s.coll == nil {
		s.coll = newCollSession(s.owner)
	}
	sub := p[0]
	body := p[1:]
	switch sub {
	case collSubOpen:
		return s.coll.handleOpen(body, out)
	case collSubGet:
		return s.coll.handleGet(body, out)
	case collSubMutBatch:
		return s.coll.handleMutBatch(body, out, s.kvHasWrites)
	case collSubQueryOpen:
		return s.coll.handleQueryOpen(body, out)
	case collSubQueryNext:
		return s.coll.handleQueryNext(body, out)
	case collSubQueryClose:
		return s.coll.handleQueryClose(body, out)
	case collSubTxnEnd:
		return s.coll.handleTxnEnd(body, out)
	case collSubRebuildVector:
		return s.coll.handleRebuildVectorIndex(body, out)
	case collSubMultiGet:
		return s.coll.handleMultiGet(body, out)
	default:
		return nil, errBadRequest
	}
}

func (cs *collSession) handleOpen(p []byte, out []byte) ([]byte, error) {
	if len(p) < 1 {
		return nil, errBadRequest
	}
	flags := p[0]
	p = p[1:]
	store, p, err := readU16Str(p)
	if err != nil {
		return nil, err
	}
	if len(p) < 3 {
		return nil, errBadRequest
	}
	engine := p[0]
	pkIdx := le.Uint16(p[1:3])
	p = p[3:]
	docFmt, p, err := readU16Str(p)
	if err != nil {
		return nil, err
	}
	indexesOpt, p, err := readU16Str(p)
	if err != nil {
		return nil, err
	}
	columnsOpt, p, err := readU16Str(p)
	if err != nil {
		return nil, err
	}
	sortKeyOpt, p, err := readU16Str(p)
	if err != nil {
		return nil, err
	}
	vecCol, p, err := readU16Str(p)
	if err != nil {
		return nil, err
	}
	if len(p) < 4 {
		return nil, errBadRequest
	}
	vecDim := le.Uint32(p[:4])
	p = p[4:]
	vecMetric, p, err := readU16Str(p)
	if err != nil {
		return nil, err
	}
	if len(p) < 2 {
		return nil, errBadRequest
	}
	numCols := int(le.Uint16(p[:2]))
	p = p[2:]
	if numCols <= 0 || numCols > 256 {
		return nil, errBadRequest
	}
	cols := make([]fdwColumnSpec, numCols)
	for i := 0; i < numCols; i++ {
		cname, rest, err := readU16Str(p)
		if err != nil {
			return nil, err
		}
		if len(rest) < 2 {
			return nil, errBadRequest
		}
		cols[i] = fdwColumnSpec{
			Name:    cname,
			Type:    rest[0],
			NotNull: rest[1] != 0,
		}
		p = rest[2:]
	}
	var vecQuant, vecRep string
	var vecRerank, vecM, vecEfC uint32
	if len(p) > 0 {
		vq, rest, qerr := readU16Str(p)
		if qerr != nil || len(rest) < 4 {
			return nil, errBadRequest
		}
		vecQuant = vq
		vecRerank = le.Uint32(rest[:4])
		rest = rest[4:]
		if len(rest) > 0 {
			if len(rest) < 8 {
				return nil, errBadRequest
			}
			vecM = le.Uint32(rest[:4])
			vecEfC = le.Uint32(rest[4:8])
			rest = rest[8:]
			if len(rest) > 0 {
				vr, rest2, rerr := readU16Str(rest)
				if rerr != nil {
					return nil, errBadRequest
				}
				vecRep = vr
				rest = rest2
			}
		}
		p = rest
	}
	if len(p) != 0 {
		return nil, errBadRequest
	}

	spec := fdwTableSpec{
		Store:                  store,
		Engine:                 engine,
		PKIdx:                  pkIdx,
		DocFormat:              docFmt,
		IndexesOpt:             indexesOpt,
		ColumnsOpt:             columnsOpt,
		SortKeyOpt:             sortKeyOpt,
		VectorCol:              vecCol,
		VectorDim:              vecDim,
		VectorMetric:           vecMetric,
		VectorQuant:            vecQuant,
		VectorRerankCandidates: vecRerank,
		VectorM:                vecM,
		VectorEfConstruction:   vecEfC,
		VectorRepresentation:   vecRep,
		Columns:                cols,
	}
	noCreate := (flags & collFlagNoCreate) != 0
	if noCreate && (flags&collFlagWrite) != 0 {
		return nil, errBadRequest
	}
	entry, found, err := cs.owner.openOrCreateCollection(spec, noCreate)
	if err != nil {
		return nil, err
	}
	if !found {
		return le.AppendUint32(out, 0), nil
	}

	if (flags & collFlagExplicitTxn) != 0 {
		cs.explicitTxn = true
		if (flags&collFlagWrite) == 0 && !cs.hasStagedWrites(store) {
			if _, err := cs.ensurePinnedRead(entry); err != nil {
				return nil, err
			}
		}
	}

	h, ok := cs.handleByStore[store]
	if !ok {
		cs.nextHandle++
		h = cs.nextHandle
		cs.handleByStore[store] = h
		cs.handles[h] = entry
	} else {
		cs.handles[h] = entry
	}
	return le.AppendUint32(out, h), nil
}

func (cs *collSession) lookupHandle(h uint32) (*collEntry, error) {
	entry, ok := cs.handles[h]
	if !ok {
		return nil, errors.New("unknown collection handle")
	}
	return entry, nil
}

func (cs *collSession) decodeStoredDocumentForEntry(entry *collEntry, raw []byte) ([]collCell, error) {
	if len(raw) >= 4 && string(raw[:4]) == "TD1D" {
		if !cs.allowDocMatCache {
			mat, err := entry.col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, err
			}
			defer func() { _ = mat.Close() }()
			jsonDoc, err := mat.StoredDocumentJSON(raw)
			if err != nil {
				return nil, err
			}
			return decodeJSONToCells(jsonDoc, entry.spec.Columns, entry.useRowAPI)
		}
		now := time.Now()
		curVer := entry.version.Load()
		cm := cs.docMat
		if cm == nil || cm.entry != entry || cm.ver != curVer || cm.mat == nil || now.Sub(cm.createdAt) >= docMatCacheTTL {
			cs.closeAllDocMats()
			mat, err := entry.col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, err
			}
			cm = &cachedDocMaterializer{entry: entry, ver: curVer, createdAt: now, mat: mat}
			cs.docMat = cm
		}
		jsonDoc, err := cm.mat.StoredDocumentJSON(raw)
		if err != nil {
			cs.closeAllDocMats()
			return nil, err
		}
		return decodeJSONToCells(jsonDoc, entry.spec.Columns, entry.useRowAPI)
	}
	return decodeJSONToCells(raw, entry.spec.Columns, entry.useRowAPI)
}

func (cs *collSession) handleGet(p []byte, out []byte) ([]byte, error) {
	if len(p) < 5 {
		return nil, errBadRequest
	}
	handle := le.Uint32(p[:4])
	flags := p[4]
	p = p[5:]
	entry, err := cs.lookupHandle(handle)
	if err != nil {
		return nil, err
	}
	pkType := entry.spec.Columns[entry.spec.PKIdx].Type
	pkBytes, p, err := readPKWire(p, pkType)
	pkNotFound := errors.Is(err, errPKOutOfRange) || errors.Is(err, errEmptyTextPK)
	if err != nil && !pkNotFound {
		return nil, err
	}
	if len(p) != 8 {
		return nil, errBadRequest
	}
	projMask := le.Uint64(p)

	explicit := (flags&collFlagExplicitTxn) != 0 || cs.explicitTxn
	if cs.hasStagedWrites(entry.spec.Store) {
		deleteReturning := !explicit && (flags&collFlagDeleteReturning) != 0
		if !deleteReturning || pkNotFound || cs.hasStagedWriteForPK(entry.spec.Store, pkBytes) {
			return nil, errors.New("ERR_RYW: read-your-writes on uncommitted collection writes is not supported")
		}
	}
	if pkNotFound {
		return append(out, 0), nil
	}

	var cells []collCell
	var found bool

	entry.mu.RLock()
	defer entry.mu.RUnlock()

	if explicit {
		cs.explicitTxn = true
		pr, err := cs.ensurePinnedReadLocked(entry)
		if err != nil {
			return nil, err
		}
		if err := cs.recordReadVersionLocked(entry.spec.Store, pr.pinnedVersion); err != nil {
			return nil, err
		}
		resp, ferr := pr.view.FetchDocumentsByID([][]byte{pkBytes}, collections.DocumentFetchOptions{})
		if ferr != nil {
			return nil, ferr
		}
		if len(resp.Results) == 1 && resp.Results[0].Found {
			found = true
			cells, err = cs.decodeStoredDocumentForEntry(entry, resp.Results[0].Document)
			if err != nil {
				return nil, err
			}
		}
	} else {
		autocommitRO := (flags&collFlagAutocommitRO) != 0 && len(cs.staged) == 0 && len(cs.readVersions) == 0
		if !autocommitRO {
			if err := cs.recordReadVersionLocked(entry.spec.Store, entry.version.Load()); err != nil {
				return nil, err
			}
		}
		if entry.useRowAPI {
			vals, ok, gerr := entry.col.GetRow(pkBytes, cs.rowValScratch[:0])
			if gerr != nil {
				return nil, gerr
			}
			cs.rowValScratch = vals[:0]
			found = ok
			if found {
				ncols := len(entry.spec.Columns)
				if cap(cs.cellScratch) < ncols {
					cs.cellScratch = make([]collCell, ncols)
				}
				cells = cs.cellScratch[:ncols]
				for i, c := range entry.spec.Columns {
					cells[i] = rowValueToCell(c, vals[i])
				}
			}
		} else {
			raw, gerr := entry.col.Get(pkBytes)
			if gerr != nil {
				return nil, gerr
			}
			if raw != nil {
				found = true
				cells, err = cs.decodeStoredDocumentForEntry(entry, raw)
				if err != nil {
					return nil, err
				}
			}
		}
	}

	if !found {
		return append(out, 0), nil
	}
	out = append(out, 1)

	if projMask == 0 {
		ncols := len(entry.spec.Columns)
		if cap(cs.typeScratch) < ncols {
			cs.typeScratch = make([]byte, ncols)
		}
		types := cs.typeScratch[:ncols]
		for i, c := range entry.spec.Columns {
			types[i] = c.Type
		}
		return appendEncodedWireRow(out, types, cells), nil
	}
	types := cs.typeScratch[:0]
	projCells := cs.projCellScratch[:0]
	for i, c := range entry.spec.Columns {
		if i < 64 && (projMask&(1<<uint(i))) != 0 {
			types = append(types, c.Type)
			projCells = append(projCells, cells[i])
		}
	}
	cs.typeScratch = types[:0]
	cs.projCellScratch = projCells[:0]
	return appendEncodedWireRow(out, types, projCells), nil
}

func (cs *collSession) handleMultiGet(p []byte, out []byte) ([]byte, error) {
	if len(p) < 9 {
		return nil, errBadRequest
	}
	handle := le.Uint32(p[:4])
	flags := p[4]
	nKeys := int(le.Uint32(p[5:9]))
	p = p[9:]
	const maxMultiGetKeys = 16384
	if nKeys < 0 || nKeys > maxMultiGetKeys {
		return nil, errBadRequest
	}
	entry, err := cs.lookupHandle(handle)
	if err != nil {
		return nil, err
	}
	pkType := entry.spec.Columns[entry.spec.PKIdx].Type
	docIDs := make([][]byte, 0, nKeys)
	seen := make(map[string]struct{}, nKeys)
	for i := 0; i < nKeys; i++ {
		pkBytes, rest, perr := readPKWire(p, pkType)
		pkNotFound := errors.Is(perr, errPKOutOfRange) || errors.Is(perr, errEmptyTextPK)
		if perr != nil && !pkNotFound {
			return nil, perr
		}
		p = rest
		if pkNotFound {
			continue
		}
		ks := string(pkBytes)
		if _, dup := seen[ks]; dup {
			continue
		}
		seen[ks] = struct{}{}
		docIDs = append(docIDs, pkBytes)
	}
	if len(p) != 8 {
		return nil, errBadRequest
	}
	projMask := le.Uint64(p)

	explicit := (flags&collFlagExplicitTxn) != 0 || cs.explicitTxn
	if cs.hasStagedWrites(entry.spec.Store) {
		return nil, errors.New("ERR_RYW: read-your-writes on uncommitted collection writes is not supported")
	}

	if len(docIDs) == 0 {
		out = le.AppendUint64(out, 0)
		out = le.AppendUint32(out, 1<<31)
		return out, nil
	}

	var outTypes []byte
	var projCols []uint16
	if projMask == 0 {
		outTypes = make([]byte, len(entry.spec.Columns))
		projCols = make([]uint16, len(entry.spec.Columns))
		for i, c := range entry.spec.Columns {
			outTypes[i] = c.Type
			projCols[i] = uint16(i)
		}
	} else {
		for i, c := range entry.spec.Columns {
			if i < 64 && (projMask&(1<<uint(i))) != 0 {
				outTypes = append(outTypes, c.Type)
				projCols = append(projCols, uint16(i))
			}
		}
	}

	entry.mu.RLock()
	defer entry.mu.RUnlock()

	var pinnedVer uint64
	if explicit {
		cs.explicitTxn = true
		pr, perr := cs.ensurePinnedReadLocked(entry)
		if perr != nil {
			return nil, perr
		}
		if rerr := cs.recordReadVersionLocked(entry.spec.Store, pr.pinnedVersion); rerr != nil {
			return nil, rerr
		}
		pinnedVer = pr.pinnedVersion
	} else {
		autocommitRO := (flags&collFlagAutocommitRO) != 0 && len(cs.staged) == 0 && len(cs.readVersions) == 0
		if !autocommitRO {
			if rerr := cs.recordReadVersionLocked(entry.spec.Store, entry.version.Load()); rerr != nil {
				return nil, rerr
			}
		}
		pinnedVer = entry.version.Load()
	}

	var mgProj *collections.RowFieldProjector
	var mgProjVals []collections.ProjectedScalar
	if entry.useRowAPI && len(projCols) > 0 && canStreamProjectTypes(outTypes) {
		projFields := make([]string, len(projCols))
		for i, ci := range projCols {
			projFields[i] = escapeTemplatePatchPath(entry.spec.Columns[ci].Name)
		}
		if p, perr := entry.col.NewRowFieldProjector(projFields, collections.RowFieldProjectorOptions{}); perr == nil {
			mgProj = p
			mgProjVals = make([]collections.ProjectedScalar, len(projCols))
		}
	}
	cur := &collCursor{
		outTypes:      outTypes,
		active:        true,
		stream:        true,
		streamMode:    collStreamMultiGet,
		entry:         entry,
		docIDs:        docIDs,
		docIDPos:      0,
		pinnedVersion: pinnedVer,
		projMask:      projMask,
		projCols:      projCols,
		proj:          mgProj,
		projVals:      mgProjVals,
		explicit:      explicit,
	}
	cidPos := len(out)
	out = le.AppendUint64(out, 0)
	out, terminal, serr := cs.encodeStreamMultiGetPageLocked(out, cur)
	if serr != nil {
		cur.close()
		return nil, serr
	}
	if !terminal {
		cs.nextCursor++
		cur.id = cs.nextCursor
		cs.cursors[cur.id] = cur
		le.PutUint64(out[cidPos:cidPos+8], cur.id)
	} else {
		cur.close()
	}
	return out, nil
}

func (cs *collSession) encodeStreamMultiGetPageLocked(out []byte, cur *collCursor) ([]byte, bool, error) {
	at := len(out)
	out = le.AppendUint32(out, 0)
	const maxPageBytes = 1 << 20
	const maxBodyBytes = maxFrame - frameHeaderLen

	if cur.streamDone || cur.docIDPos >= len(cur.docIDs) {
		cur.streamDone = true
		le.PutUint32(out[at:at+4], 1<<31)
		return out, true, nil
	}

	entry := cur.entry
	if !cur.explicit && cur.pinnedVersion != 0 && entry.version.Load() != cur.pinnedVersion {
		return nil, false, errors.New("ERR_UNSUPPORTED: concurrent modification invalidated multi-point cursor")
	}

	var view *collections.CollectionReadView
	if cur.explicit {
		pr, perr := cs.ensurePinnedReadLocked(entry)
		if perr != nil {
			return nil, false, perr
		}
		view = pr.view
	} else {
		v, verr := entry.col.OpenCollectionReadView()
		if verr != nil {
			return nil, false, verr
		}
		defer v.Close()
		view = v
	}

	const fetchChunk = 256
	startLen := len(out)
	n := 0
	pageFull := false
	for cur.docIDPos < len(cur.docIDs) && len(out)-startLen < maxPageBytes && !pageFull {
		endPos := cur.docIDPos + fetchChunk
		if endPos > len(cur.docIDs) {
			endPos = len(cur.docIDs)
		}
		resp, ferr := view.FetchDocumentsByID(cur.docIDs[cur.docIDPos:endPos], collections.DocumentFetchOptions{})
		if ferr != nil {
			return nil, false, ferr
		}
		for _, res := range resp.Results {
			if !res.Found {
				cur.docIDPos++
				continue
			}
			prevLen := len(out)
			if cur.proj != nil {
				if _, perr := cur.proj.Extract(res.Document, cur.projVals); perr != nil {
					return nil, false, perr
				}
				var ok bool
				out, ok = appendProjectedWireRow(out, cur.outTypes, cur.projVals)
				if !ok {
					return nil, false, errors.New("ERR_UNSUPPORTED: projected value type mismatch on MultiGet stream")
				}
			} else {
				cells, derr := cs.decodeStoredDocumentForEntry(entry, res.Document)
				if derr != nil {
					return nil, false, derr
				}
				if cur.projMask == 0 {
					out = appendEncodedWireRow(out, cur.outTypes, cells)
				} else {
					projCells := cs.projCellScratch[:0]
					for i := range entry.spec.Columns {
						if i < 64 && (cur.projMask&(1<<uint(i))) != 0 {
							projCells = append(projCells, cells[i])
						}
					}
					cs.projCellScratch = projCells[:0]
					out = appendEncodedWireRow(out, cur.outTypes, projCells)
				}
			}
			if len(out) > maxBodyBytes {
				if n > 0 {
					out = out[:prevLen]
					pageFull = true
					break
				}
				return nil, false, fmt.Errorf("ERR_FRAME_LIMIT: single result row exceeds maximum IPC frame size (%d bytes)", maxBodyBytes)
			}
			n++
			cur.docIDPos++
			if len(out)-startLen >= maxPageBytes {
				pageFull = true
				break
			}
		}
	}

	terminal := cur.docIDPos >= len(cur.docIDs)
	if terminal {
		cur.streamDone = true
	}
	flags := uint32(n)
	if terminal {
		flags |= 1 << 31
	}
	le.PutUint32(out[at:at+4], flags)
	return out, terminal, nil
}

func (cs *collSession) handleMutBatch(p []byte, out []byte, kvHasWrites bool) ([]byte, error) {
	if len(p) < 9 {
		return nil, errBadRequest
	}
	handle := le.Uint32(p[:4])
	flags := p[4]
	numOps := le.Uint32(p[5:9])
	p = p[9:]
	if numOps == 0 || numOps > 4096 {
		return nil, errBadRequest
	}
	entry, err := cs.lookupHandle(handle)
	if err != nil {
		return nil, err
	}
	pkType := entry.spec.Columns[entry.spec.PKIdx].Type
	explicit := (flags&collFlagExplicitTxn) != 0 || cs.explicitTxn

	ops := make([]stagedMutOp, 0, numOps)
	var batchBytes int64
	for i := uint32(0); i < numOps; i++ {
		if len(p) < 1 {
			return nil, errBadRequest
		}
		opType := p[0]
		p = p[1:]
		switch opType {
		case collMutInsert:
			cells, rest, approx, derr := decodeWireRow(p, entry.spec)
			if derr != nil {
				return nil, derr
			}
			pk, perr := encodePKBytes(pkType, cells[entry.spec.PKIdx])
			if perr != nil {
				return nil, perr
			}
			p = rest
			batchBytes += approx + int64(len(cells))*64 + 128 + int64(len(pk))*2
			ops = append(ops, stagedMutOp{op: collMutInsert, newPK: pk, cells: cells})
		case collMutUpdate:
			oldPK, rest, perr := readPKWire(p, pkType)
			if perr != nil {
				return nil, perr
			}
			if len(rest) < 8 {
				return nil, errBadRequest
			}
			changedMask := le.Uint64(rest[:8])
			rest = rest[8:]
			cells, rest, approx, derr := decodeWireRow(rest, entry.spec)
			if derr != nil {
				return nil, derr
			}
			newPK, perr := encodePKBytes(pkType, cells[entry.spec.PKIdx])
			if perr != nil {
				return nil, perr
			}
			if !bytes.Equal(oldPK, newPK) {
				return nil, errors.New("ERR_UNSUPPORTED: TreeDB primary key updates are unsupported")
			}
			p = rest
			batchBytes += approx + int64(len(cells))*64 + 128 + int64(len(oldPK)+len(newPK)) + int64(len(oldPK))
			ops = append(ops, stagedMutOp{op: collMutUpdate, oldPK: oldPK, newPK: newPK, changedMask: changedMask, cells: cells})
		case collMutDelete:
			oldPK, rest, perr := readPKWire(p, pkType)
			if perr != nil {
				return nil, perr
			}
			p = rest
			batchBytes += 128 + int64(len(oldPK))*2
			ops = append(ops, stagedMutOp{op: collMutDelete, oldPK: oldPK})
		default:
			return nil, errBadRequest
		}
	}
	if len(p) != 0 {
		return nil, errBadRequest
	}

	if kvHasWrites {
		return nil, errors.New("ERR_UNSUPPORTED: cannot modify multiple TreeDB stores in one transaction")
	}
	if len(cs.staged) > 0 {
		if _, ok := cs.staged[entry.spec.Store]; !ok {
			return nil, errors.New("ERR_UNSUPPORTED: cannot modify multiple TreeDB stores in one transaction")
		}
	}
	if explicit {
		cs.explicitTxn = true
	}
	if batchBytes > collMaxStagingBytes || cs.stagedBytes > collMaxStagingBytes-batchBytes {
		return nil, fmt.Errorf("ERR_STAGING_LIMIT: transaction staging buffer exceeded 64 MiB limit")
	}
	st, ok := cs.staged[entry.spec.Store]
	if !ok {
		st = &stagedCollectionTxn{
			entry:     entry,
			stagedPKs: make(map[string]struct{}, len(ops)),
		}
		cs.staged[entry.spec.Store] = st
	} else if st.stagedPKs == nil {
		st.stagedPKs = make(map[string]struct{}, len(ops))
	}
	st.ops = append(st.ops, ops...)
	for _, op := range ops {
		if len(op.oldPK) > 0 {
			st.stagedPKs[string(op.oldPK)] = struct{}{}
		}
		if len(op.newPK) > 0 {
			st.stagedPKs[string(op.newPK)] = struct{}{}
		}
	}
	cs.stagedBytes += batchBytes
	return le.AppendUint32(out, numOps), nil
}

func mapCollectionWriteErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, collections.ErrDocumentExists) {
		return fmt.Errorf("ERR_DUP: %w", err)
	}
	return err
}

func mapQueryExecErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, query.ErrMemoryLimitExceeded) || errors.Is(err, query.ErrResultSizeExceeded) {
		return fmt.Errorf("ERR_QUERY_LIMIT: %w", err)
	}
	return err
}

func escapeTemplatePatchPath(name string) string {
	if strings.IndexByte(name, '\\') < 0 && strings.IndexByte(name, '.') < 0 {
		return name
	}
	var b strings.Builder
	b.Grow(len(name) + 4)
	for i := 0; i < len(name); i++ {
		if name[i] == '\\' || name[i] == '.' {
			b.WriteByte('\\')
		}
		b.WriteByte(name[i])
	}
	return b.String()
}

func buildTemplateV1Patches(entry *collEntry, cells []collCell, changedMask uint64) ([]collections.TemplateV1FieldPatch, error) {
	patches := make([]collections.TemplateV1FieldPatch, 0, len(entry.spec.Columns))
	for ci, col := range entry.spec.Columns {
		if uint16(ci) == entry.spec.PKIdx {
			continue
		}
		if changedMask != 0 && ci < 64 && (changedMask&(1<<uint(ci))) == 0 {
			continue
		}
		path := escapeTemplatePatchPath(col.Name)
		c := cells[ci]
		if c.isNull {
			if !entry.useRowAPI && col.Type == colTypeJSONB {
				patches = append(patches, collections.PatchUnset(path))
			} else {
				patches = append(patches, collections.PatchSetNull(path))
			}
			continue
		}
		switch col.Type {
		case colTypeInt8:
			patches = append(patches, collections.PatchSetInt64(path, c.i64))
		case colTypeInt4:
			patches = append(patches, collections.PatchSetInt64(path, int64(c.i32)))
		case colTypeFloat8:
			if !entry.useRowAPI && (math.IsNaN(c.f64) || math.IsInf(c.f64, 0)) {
				return nil, fmt.Errorf("ERR_UNSUPPORTED: NaN/Inf float8 not supported in document column %q", col.Name)
			}
			patches = append(patches, collections.PatchSetFloat64(path, c.f64))
		case colTypeBool:
			patches = append(patches, collections.PatchSetBool(path, c.b))
		case colTypeText:
			patches = append(patches, collections.PatchSetString(path, c.str))
		case colTypeBytea:
			if entry.useRowAPI {
				patches = append(patches, collections.PatchSetBytes(path, c.raw))
			} else {
				patches = append(patches, collections.PatchSetString(path, base64.StdEncoding.EncodeToString(c.raw)))
			}
		case colTypeJSONB:
			trimmed := strings.TrimSpace(c.str)
			if entry.useRowAPI && (trimmed == "" || trimmed == "null") {
				patches = append(patches, collections.PatchSetRawJSON(path, pgfdwJSONBNullSentinelJSON))
			} else if trimmed == "" {
				patches = append(patches, collections.PatchSetRawJSON(path, []byte("null")))
			} else {
				patches = append(patches, collections.PatchSetRawJSON(path, []byte(trimmed)))
			}
		case colTypeFloat4Array:
			if entry.useRowAPI {
				patches = append(patches, collections.PatchSetFloat32Vector(path, c.vec))
			} else {
				var buf bytes.Buffer
				buf.WriteByte('[')
				for k, f := range c.vec {
					if k > 0 {
						buf.WriteByte(',')
					}
					if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
						return nil, fmt.Errorf("ERR_UNSUPPORTED: NaN/Inf in float4[] column %q", col.Name)
					}
					buf.WriteString(strconv.FormatFloat(float64(f), 'g', -1, 32))
				}
				buf.WriteByte(']')
				patches = append(patches, collections.PatchSetRawJSON(path, buf.Bytes()))
			}
		default:
			return nil, fmt.Errorf("ERR_UNSUPPORTED: unsupported column type %d", col.Type)
		}
	}
	return patches, nil
}

type collRowSnap struct {
	cells []collCell
}

func (cs *collSession) readLiveRowLocked(entry *collEntry, pk []byte) (*collRowSnap, error) {
	if entry.useRowAPI {
		vals, ok, err := entry.col.GetRow(pk, cs.rowValScratch[:0])
		if err != nil {
			return nil, err
		}
		cs.rowValScratch = vals[:0]
		if !ok {
			return nil, nil
		}
		cells := make([]collCell, len(entry.spec.Columns))
		for i, c := range entry.spec.Columns {
			cells[i] = rowValueToCell(c, vals[i])
		}
		return &collRowSnap{cells: cells}, nil
	}
	raw, err := entry.col.Get(pk)
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, nil
	}
	cells, err := cs.decodeStoredDocumentForEntry(entry, raw)
	if err != nil {
		return nil, err
	}
	return &collRowSnap{cells: cells}, nil
}

func validateOpCells(entry *collEntry, cells []collCell) error {
	if len(cells) != len(entry.spec.Columns) {
		return errBadRequest
	}
	for i, col := range entry.spec.Columns {
		c := cells[i]
		if c.isNull {
			if col.NotNull || uint16(i) == entry.spec.PKIdx {
				return fmt.Errorf("ERR_NOT_NULL: column %q cannot be NULL", col.Name)
			}
			continue
		}
		if col.Type == colTypeFloat4Array && entry.spec.VectorCol != "" && col.Name == entry.spec.VectorCol {
			if uint32(len(c.vec)) != entry.spec.VectorDim {
				return fmt.Errorf("ERR_UNSUPPORTED: vector column %q dimension %d != expected %d", col.Name, len(c.vec), entry.spec.VectorDim)
			}
		}
		if !entry.useRowAPI {
			if col.Type == colTypeFloat8 && (math.IsNaN(c.f64) || math.IsInf(c.f64, 0)) {
				return fmt.Errorf("ERR_UNSUPPORTED: NaN/Inf float8 not supported in JSON document column %q", col.Name)
			}
			if col.Type == colTypeFloat4Array {
				for _, f := range c.vec {
					if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
						return fmt.Errorf("ERR_UNSUPPORTED: NaN/Inf in float4[] column %q", col.Name)
					}
				}
			}
		}
	}
	return nil
}

func restoreSingleRowLocked(entry *collEntry, pk []byte, orig *collRowSnap) error {
	if orig == nil {
		_, err := entry.col.DeleteDocument(pk)
		return err
	}
	// Try in-place restore first; if row was deleted, re-insert it.
	if entry.useTypedBatchAdmission {
		retained, cols, err := buildTypedBatchInputs(entry, []stagedMutOp{{cells: orig.cells}})
		if err != nil {
			return err
		}
		results, rerr := entry.col.ReplaceTypedBatch([][]byte{pk}, retained, cols)
		if rerr != nil {
			return rerr
		}
		if len(results) == 1 && results[0].Matched {
			return nil
		}
		_, _, err = entry.col.InsertTypedBatchWithStats([][]byte{pk}, retained, cols)
		return err
	}
	if entry.isTemplateV1 {
		if patches, err := buildTemplateV1Patches(entry, orig.cells, 0); err == nil {
			if matched, _, _, uerr := entry.col.UpdateTemplateV1Patch(pk, patches); uerr == nil && matched {
				return nil
			}
		}
		if _, err := entry.col.DeleteDocument(pk); err != nil {
			return err
		}
		if entry.useRowAPI {
			row := make([]collections.RowValue, len(entry.spec.Columns))
			for ci, col := range entry.spec.Columns {
				row[ci] = cellToRowValue(col, orig.cells[ci])
			}
			_, err := entry.col.InsertRowBatch([][]byte{pk}, [][]collections.RowValue{row})
			return err
		}
		doc, err := encodeCellsToJSON(entry.spec.Columns, orig.cells)
		if err != nil {
			return err
		}
		return insertJSONDocs(entry, [][]byte{pk}, [][]byte{doc})
	}
	doc, err := encodeCellsToJSON(entry.spec.Columns, orig.cells)
	if err != nil {
		return err
	}
	matched, err := entry.col.Replace(pk, doc)
	if err != nil {
		return err
	}
	if matched {
		return nil
	}
	return insertJSONDocs(entry, [][]byte{pk}, [][]byte{doc})
}

func (cs *collSession) applyOpsToCollection(entry *collEntry, ops []stagedMutOp, expectedVersion *uint64, syncDurability func() error) error {
	if len(ops) == 0 {
		return nil
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()

	if expectedVersion != nil && entry.version.Load() != *expectedVersion {
		return fmt.Errorf("ERR_CONFLICT: concurrent write on %q invalidated read version before commit (%d != %d)", entry.spec.Store, entry.version.Load(), *expectedVersion)
	}
	entry.closeVectorSearcherLocked()

	// Fast path for pure-INSERT batches (e.g., COPY / InsertRowBatch):
	// InsertRowBatch and InsertBatch are already atomic all-or-nothing in TreeDB.
	allInserts := true
	for _, op := range ops {
		if op.op != collMutInsert {
			allInserts = false
			break
		}
	}
	if allInserts {
		seen := make(map[string]struct{}, len(ops))
		ids := make([][]byte, len(ops))
		for k, op := range ops {
			if err := validateOpCells(entry, op.cells); err != nil {
				return err
			}
			key := string(op.newPK)
			if _, dup := seen[key]; dup {
				return fmt.Errorf("ERR_DUP: duplicate primary key in batch")
			}
			seen[key] = struct{}{}
			ids[k] = op.newPK
		}
		if entry.useRowAPI {
			numCols := len(entry.spec.Columns)
			rows := make([][]collections.RowValue, len(ops))
			flat := make([]collections.RowValue, len(ops)*numCols)
			for k, op := range ops {
				row := flat[k*numCols : (k+1)*numCols]
				for ci, col := range entry.spec.Columns {
					row[ci] = cellToRowValue(col, op.cells[ci])
				}
				rows[k] = row
			}
			if _, err := entry.col.InsertRowBatch(ids, rows); err != nil {
				return mapCollectionWriteErr(err)
			}
		} else {
			if err := insertCellsBatch(entry, ids, ops); err != nil {
				return mapCollectionWriteErr(err)
			}
		}
		if syncDurability != nil {
			if serr := syncDurability(); serr != nil {
				if _, rerr := entry.col.DeleteBatch(ids); rerr != nil {
					entry.version.Add(1)
					return fmt.Errorf("%w (rollback restore failed: %w)", serr, rerr)
				}
				return serr
			}
		}
		entry.version.Add(1)
		return nil
	}

	// Fast path for pure unique-PK TemplateV1 UPDATE batches:
	// Pre-validate all cells/patches and capture raw stored bytes via one
	// CollectionReadView.FetchDocumentsByID call (1 snapshot instead of N GetRow
	// calls, zero cell decoding on the happy path; decode/restore only on error).
	if entry.isTemplateV1 {
		allUniqueUpdates := true
		seenPK := make(map[string]struct{}, len(ops))
		for _, op := range ops {
			if op.op != collMutUpdate || !bytes.Equal(op.oldPK, op.newPK) {
				allUniqueUpdates = false
				break
			}
			k := string(op.oldPK)
			if _, dup := seenPK[k]; dup {
				allUniqueUpdates = false
				break
			}
			seenPK[k] = struct{}{}
		}
		if allUniqueUpdates {
			pks := make([][]byte, len(ops))
			items := make([]collections.TemplateV1PatchBatchItem, 0, len(ops))
			for k, op := range ops {
				if err := validateOpCells(entry, op.cells); err != nil {
					return err
				}
				patches, err := buildTemplateV1Patches(entry, op.cells, op.changedMask)
				if err != nil {
					return err
				}
				pks[k] = op.oldPK
				if len(patches) > 0 {
					items = append(items, collections.TemplateV1PatchBatchItem{
						DocumentID: op.oldPK,
						Patches:    patches,
					})
				}
			}
			view, verr := entry.col.OpenCollectionReadView()
			if verr != nil {
				return verr
			}
			resp, ferr := view.FetchDocumentsByID(pks, collections.DocumentFetchOptions{})
			_ = view.Close()
			if ferr != nil {
				return ferr
			}
			if len(resp.Results) != len(pks) {
				return errMissingRow
			}
			for _, r := range resp.Results {
				if !r.Found {
					return errMissingRow
				}
			}
			if len(items) > 0 {
				restoreCaptured := func(cause error) error {
					var restoreErrs []error
					for k, pk := range pks {
						cells, derr := cs.decodeStoredDocumentForEntry(entry, resp.Results[k].Document)
						if derr != nil {
							restoreErrs = append(restoreErrs, fmt.Errorf("pk %x decode: %w", pk, derr))
							continue
						}
						if rerr := restoreSingleRowLocked(entry, pk, &collRowSnap{cells: cells}); rerr != nil {
							restoreErrs = append(restoreErrs, fmt.Errorf("pk %x: %w", pk, rerr))
						}
					}
					if len(restoreErrs) > 0 {
						entry.version.Add(1)
						return fmt.Errorf("%w (rollback restore failed: %w)", cause, errors.Join(restoreErrs...))
					}
					return cause
				}
				results, _, uerr := entry.col.UpdateTemplateV1PatchBatch(items)
				if uerr != nil {
					return restoreCaptured(uerr)
				}
				if len(results) != len(items) {
					return restoreCaptured(errMissingRow)
				}
				for _, r := range results {
					if !r.Matched {
						return restoreCaptured(errMissingRow)
					}
				}
				if syncDurability != nil {
					if serr := syncDurability(); serr != nil {
						return restoreCaptured(serr)
					}
				}
				entry.version.Add(1)
			}
			return nil
		}
	}

	// General atomic path: pre-validate ALL ops against current live state
	// and capture original row snapshots so any mid-apply error rolls back cleanly.
	orig := make(map[string]*collRowSnap, len(ops))
	sim := make(map[string]*collRowSnap, len(ops))
	loadOrig := func(pk []byte) (*collRowSnap, error) {
		k := string(pk)
		if cur, ok := sim[k]; ok {
			return cur, nil
		}
		snap, err := cs.readLiveRowLocked(entry, pk)
		if err != nil {
			return nil, err
		}
		orig[k] = snap
		sim[k] = snap
		return snap, nil
	}

	for _, op := range ops {
		switch op.op {
		case collMutInsert:
			if err := validateOpCells(entry, op.cells); err != nil {
				return err
			}
			cur, err := loadOrig(op.newPK)
			if err != nil {
				return err
			}
			if cur != nil {
				return fmt.Errorf("ERR_DUP: %w", collections.ErrDocumentExists)
			}
			sim[string(op.newPK)] = &collRowSnap{cells: op.cells}
		case collMutUpdate:
			if !bytes.Equal(op.oldPK, op.newPK) {
				return errors.New("ERR_UNSUPPORTED: TreeDB primary key updates are unsupported")
			}
			if err := validateOpCells(entry, op.cells); err != nil {
				return err
			}
			cur, err := loadOrig(op.oldPK)
			if err != nil {
				return err
			}
			if cur == nil {
				return errMissingRow
			}
			sim[string(op.oldPK)] = &collRowSnap{cells: op.cells}
		case collMutDelete:
			cur, err := loadOrig(op.oldPK)
			if err != nil {
				return err
			}
			if cur == nil {
				return errMissingRow
			}
			sim[string(op.oldPK)] = nil
		default:
			return errBadRequest
		}
	}

	touched := make(map[string][]byte, len(orig))
	recordTouched := func(pk []byte) {
		touched[string(pk)] = pk
	}
	mutated := false
	rollback := func(cause error) error {
		var restoreErrs []error
		for k, pk := range touched {
			if rerr := restoreSingleRowLocked(entry, pk, orig[k]); rerr != nil {
				restoreErrs = append(restoreErrs, fmt.Errorf("pk %x: %w", pk, rerr))
			}
		}
		if len(restoreErrs) > 0 {
			entry.version.Add(1)
			return fmt.Errorf("%w (rollback restore failed: %w)", cause, errors.Join(restoreErrs...))
		}
		return cause
	}

	i := 0
	for i < len(ops) {
		switch ops[i].op {
		case collMutInsert:
			j := i
			for j < len(ops) && ops[j].op == collMutInsert {
				j++
			}
			ids := make([][]byte, j-i)
			for k := 0; k < j-i; k++ {
				ids[k] = ops[i+k].newPK
				recordTouched(ids[k])
			}
			var err error
			if entry.useRowAPI {
				rows := make([][]collections.RowValue, j-i)
				numCols := len(entry.spec.Columns)
				flat := make([]collections.RowValue, (j-i)*numCols)
				for k := 0; k < j-i; k++ {
					row := flat[k*numCols : (k+1)*numCols]
					for ci, col := range entry.spec.Columns {
						row[ci] = cellToRowValue(col, ops[i+k].cells[ci])
					}
					rows[k] = row
				}
				_, err = entry.col.InsertRowBatch(ids, rows)
			} else {
				err = insertCellsBatch(entry, ids, ops[i:j])
			}
			if err != nil {
				return rollback(mapCollectionWriteErr(err))
			}
			mutated = true
			i = j

		case collMutDelete:
			j := i
			for j < len(ops) && ops[j].op == collMutDelete {
				j++
			}
			ids := make([][]byte, j-i)
			for k := 0; k < j-i; k++ {
				ids[k] = ops[i+k].oldPK
				recordTouched(ids[k])
			}
			if _, err := entry.col.DeleteBatch(ids); err != nil {
				return rollback(err)
			}
			mutated = true
			i = j

		case collMutUpdate:
			if entry.isTemplateV1 {
				seenPK := make(map[string]struct{})
				items := make([]collections.TemplateV1PatchBatchItem, 0, 8)
				j := i
				for j < len(ops) && ops[j].op == collMutUpdate && bytes.Equal(ops[j].oldPK, ops[j].newPK) {
					key := string(ops[j].oldPK)
					if _, dup := seenPK[key]; dup {
						break
					}
					patches, err := buildTemplateV1Patches(entry, ops[j].cells, ops[j].changedMask)
					if err != nil {
						return rollback(err)
					}
					seenPK[key] = struct{}{}
					recordTouched(ops[j].oldPK)
					if len(patches) > 0 {
						items = append(items, collections.TemplateV1PatchBatchItem{
							DocumentID: ops[j].oldPK,
							Patches:    patches,
						})
					}
					j++
				}
				if j == i {
					return rollback(errors.New("ERR_UNSUPPORTED: TreeDB primary key updates are unsupported"))
				}
				if len(items) > 0 {
					results, _, uerr := entry.col.UpdateTemplateV1PatchBatch(items)
					if uerr != nil {
						return rollback(uerr)
					}
					if len(results) != len(items) {
						return rollback(errMissingRow)
					}
					for _, r := range results {
						if !r.Matched {
							return rollback(errMissingRow)
						}
					}
					mutated = true
				}
				i = j
				continue
			}
			op := ops[i]
			recordTouched(op.oldPK)
			if entry.useTypedBatchAdmission {
				retained, cols, berr := buildTypedBatchInputs(entry, []stagedMutOp{op})
				if berr != nil {
					return rollback(berr)
				}
				results, uerr := entry.col.ReplaceTypedBatch([][]byte{op.oldPK}, retained, cols)
				if uerr != nil {
					return rollback(uerr)
				}
				if len(results) != 1 || !results[0].Matched {
					return rollback(errMissingRow)
				}
				mutated = true
				i++
				continue
			}
			doc, err := encodeCellsToJSON(entry.spec.Columns, op.cells)
			if err != nil {
				return rollback(err)
			}
			matched, uerr := entry.col.Replace(op.oldPK, doc)
			if uerr != nil {
				return rollback(uerr)
			}
			if !matched {
				return rollback(errMissingRow)
			}
			mutated = true
			i++
		}
	}
	if mutated && syncDurability != nil {
		if serr := syncDurability(); serr != nil {
			return rollback(serr)
		}
	}
	if mutated {
		entry.version.Add(1)
	}
	return nil
}

func (cs *collSession) handleTxnEnd(p []byte, out []byte) ([]byte, error) {
	if len(p) != 1 {
		return nil, errBadRequest
	}
	commit := p[0] != 0
	cs.closeAllCursors()
	cs.closeAllPinnedReads()

	if !commit {
		cs.clearStaged()
		cs.clearReadVersions()
		return out, nil
	}

	readVers := cs.readVersions
	cs.clearReadVersions()

	// Commit all staged writes (both autocommit and explicit-txn) atomically per collection,
	// running durability flush/sync under entry.mu.Lock() before bumping version or unlocking.
	for store, st := range cs.staged {
		if len(st.ops) == 0 {
			continue
		}
		entry := st.entry
		var expectedVersion *uint64
		if rv, ok := readVers[store]; ok {
			v := rv
			expectedVersion = &v
		}
		syncDurability := func() error {
			if err := entry.col.Flush(); err != nil {
				return err
			}
			if _, err := cs.owner.colMgr.SyncForStandaloneWriteConcern(); err != nil {
				return err
			}
			return nil
		}
		if err := cs.applyOpsToCollection(entry, st.ops, expectedVersion, syncDurability); err != nil {
			cs.clearStaged()
			return nil, err
		}
	}
	cs.clearStaged()
	return out, nil
}

// --- Query / Aggregate / Vector ANN Execution ---

type wireAggOutSpec struct {
	op       byte
	colIdx   uint16
	outType  byte
	jsonPath string
}

func fieldPathForCol(spec fdwTableSpec, colIdx uint16, jsonPath string) (string, error) {
	if int(colIdx) >= len(spec.Columns) {
		return "", fmt.Errorf("invalid column index %d", colIdx)
	}
	base := spec.Columns[colIdx].Name
	if jsonPath == "" {
		return base, nil
	}
	return base + "." + jsonPath, nil
}

func mapRouteName(route query.RouteKind, isAgg bool, isVector bool, hasFilter bool) string {
	switch route {
	case query.RouteColumnSidecar:
		if isAgg {
			return "collection_column_agg"
		}
		return "collection_column_scan"
	case query.RouteCoveringIndex:
		if isAgg {
			return "collection_covering_index_agg"
		}
		return "collection_covering_index_scan"
	case query.RouteVectorFilteredANN:
		if hasFilter {
			return "collection_vector_filtered_ann"
		}
		return "collection_vector_ann"
	case query.RoutePrimaryKeyRange:
		return "collection_pk_range"
	case query.RouteLateMaterializedTopN:
		return "collection_topn_scan"
	case query.RouteIndexedRowScan:
		return "collection_index_scan"
	default:
		if isVector {
			if hasFilter {
				return "collection_vector_filtered_ann"
			}
			return "collection_vector_ann"
		}
		if isAgg {
			return "collection_agg"
		}
		return "collection_scan"
	}
}

func (cs *collSession) handleQueryOpen(p []byte, out []byte) ([]byte, error) {
	if len(p) < 7 {
		return nil, errBadRequest
	}
	handle := le.Uint32(p[:4])
	flags := p[4]
	numProj := int(le.Uint16(p[5:7]))
	p = p[7:]

	entry, err := cs.lookupHandle(handle)
	if err != nil {
		return nil, err
	}
	explainOnly := (flags & collQueryFlagExplainOnly) != 0
	isAgg := (flags & collQueryFlagIsAgg) != 0
	isVector := (flags & collQueryFlagIsVector) != 0
	explicit := !explainOnly && ((flags&collQueryFlagExplicitTxn) != 0 || cs.explicitTxn)

	if !explainOnly {
		if len(cs.cursors) >= maxCursors {
			return nil, errors.New("ERR_CURSOR_LIMIT: too many open collection cursors (max 16)")
		}
	}
	if !explainOnly && cs.hasStagedWrites(entry.spec.Store) {
		return nil, errors.New("ERR_RYW: read-your-writes on uncommitted collection writes in an explicit transaction is not supported")
	}

	var projCols []uint16
	var aggSpecs []wireAggOutSpec
	var outTypes []byte

	if isAgg {
		if numProj <= 0 || numProj > 64 {
			return nil, errBadRequest
		}
		aggSpecs = make([]wireAggOutSpec, numProj)
		outTypes = make([]byte, numProj)
		for i := 0; i < numProj; i++ {
			if len(p) < 4 {
				return nil, errBadRequest
			}
			op := p[0]
			colIdx := le.Uint16(p[1:3])
			outType := p[3]
			p = p[4:]
			jpath, rest, rerr := readU16Str(p)
			if rerr != nil {
				return nil, rerr
			}
			p = rest
			aggSpecs[i] = wireAggOutSpec{op: op, colIdx: colIdx, outType: outType, jsonPath: jpath}
			outTypes[i] = outType
		}
	} else {
		if numProj < 0 || numProj > 256 || len(p) < numProj*2 {
			return nil, errBadRequest
		}
		projCols = make([]uint16, numProj)
		outTypes = make([]byte, numProj)
		for i := 0; i < numProj; i++ {
			ci := le.Uint16(p[:2])
			p = p[2:]
			projCols[i] = ci
			if ci == collColScore {
				outTypes[i] = colTypeFloat8
			} else if int(ci) < len(entry.spec.Columns) {
				outTypes[i] = entry.spec.Columns[ci].Type
			} else {
				return nil, errBadRequest
			}
		}
	}

	// Read WHERE predicates.
	if len(p) < 2 {
		return nil, errBadRequest
	}
	numPreds := int(le.Uint16(p[:2]))
	p = p[2:]
	if numPreds > 256 {
		return nil, errBadRequest
	}

	var wirePreds []wirePredSpec
	var filterExpr *query.Expr
	pkCol := entry.spec.Columns[entry.spec.PKIdx]
	hasPKRangePred := false
	for i := 0; i < numPreds; i++ {
		if len(p) < 2 {
			return nil, errBadRequest
		}
		colIdx := le.Uint16(p[:2])
		p = p[2:]
		jpath, rest, rerr := readU16Str(p)
		if rerr != nil {
			return nil, rerr
		}
		p = rest
		if len(p) < 2 {
			return nil, errBadRequest
		}
		predOp := p[0]
		litType := p[1]
		p = p[2:]

		var lit query.Value
		var litInt64 int64
		var litFloat64 float64
		var litBool bool
		var litStr string
		switch litType {
		case collLitNone:
		case collLitInt64:
			if len(p) < 8 {
				return nil, errBadRequest
			}
			litInt64 = int64(le.Uint64(p[:8]))
			lit = query.Int64Value(litInt64)
			p = p[8:]
		case collLitFloat64:
			if len(p) < 8 {
				return nil, errBadRequest
			}
			litFloat64 = math.Float64frombits(le.Uint64(p[:8]))
			lit = query.Float64Value(litFloat64)
			p = p[8:]
		case collLitBool:
			if len(p) < 1 {
				return nil, errBadRequest
			}
			litBool = p[0] != 0
			lit = query.BoolValue(litBool)
			p = p[1:]
		case collLitText:
			b, rest, rerr := readU32Bytes(p)
			if rerr != nil {
				return nil, rerr
			}
			litStr = string(b)
			lit = query.StringValue(litStr)
			p = rest
		default:
			return nil, errBadRequest
		}

		fpath, ferr := fieldPathForCol(entry.spec, colIdx, jpath)
		if ferr != nil {
			return nil, ferr
		}
		// Translate PG primary-key comparisons (int8/int4/text) into byte-order-preserving
		// _id comparisons so TreeDB/query plans RoutePrimaryKeyRange (collection_pk_range).
		if colIdx == entry.spec.PKIdx && jpath == "" {
			switch predOp {
			case collPredEq, collPredLt, collPredLte, collPredGt, collPredGte:
				switch pkCol.Type {
				case colTypeInt8, colTypeInt4:
					if litType == collLitInt64 {
						if pkBytes, perr := encodePKBytes(colTypeInt8, collCell{i64: litInt64}); perr == nil {
							fpath = "_id"
							lit = query.StringValue(string(pkBytes))
							hasPKRangePred = true
						}
					}
				case colTypeText:
					if litType == collLitText {
						fpath = "_id"
						hasPKRangePred = true
					}
				}
			}
		}
		var pred *query.Expr
		switch predOp {
		case collPredEq:
			pred = query.Eq(query.Field(fpath), query.Lit(lit))
		case collPredNeq:
			pred = query.Neq(query.Field(fpath), query.Lit(lit))
		case collPredLt:
			pred = query.Lt(query.Field(fpath), query.Lit(lit))
		case collPredLte:
			pred = query.Lte(query.Field(fpath), query.Lit(lit))
		case collPredGt:
			pred = query.Gt(query.Field(fpath), query.Lit(lit))
		case collPredGte:
			pred = query.Gte(query.Field(fpath), query.Lit(lit))
		case collPredIsNull:
			pred = query.IsNull(query.Field(fpath))
		case collPredIsNotNull:
			pred = query.IsNotNull(query.Field(fpath))
		default:
			return nil, errBadRequest
		}
		wirePreds = append(wirePreds, wirePredSpec{
			colIdx:  colIdx,
			jpath:   jpath,
			op:      predOp,
			litType: litType,
			i64:     litInt64,
			f64:     litFloat64,
			b:       litBool,
			str:     litStr,
		})
		if filterExpr == nil {
			filterExpr = pred
		} else {
			filterExpr = query.And(filterExpr, pred)
		}
	}

	// Read ORDER BY specs.
	if len(p) < 2 {
		return nil, errBadRequest
	}
	numOrders := int(le.Uint16(p[:2]))
	p = p[2:]
	if numOrders > 64 {
		return nil, errBadRequest
	}
	orders := make([]query.OrderBySpec, 0, numOrders)
	for i := 0; i < numOrders; i++ {
		if len(p) < 2 {
			return nil, errBadRequest
		}
		colIdx := le.Uint16(p[:2])
		p = p[2:]
		jpath, rest, rerr := readU16Str(p)
		if rerr != nil {
			return nil, rerr
		}
		if len(rest) < 1 {
			return nil, errBadRequest
		}
		oflags := rest[0]
		p = rest[1:]
		fpath, ferr := fieldPathForCol(entry.spec, colIdx, jpath)
		if ferr != nil {
			return nil, ferr
		}
		orders = append(orders, query.OrderBySpec{
			Field:     fpath,
			Desc:      (oflags & 0x01) != 0,
			NullsLast: (oflags & 0x02) != 0,
		})
	}
	if hasPKRangePred && len(orders) == 1 && orders[0].Field == pkCol.Name {
		orders[0].Field = "_id"
	}

	if len(p) < 16 {
		return nil, errBadRequest
	}
	limitVal := int64(le.Uint64(p[:8]))
	offsetVal := int64(le.Uint64(p[8:16]))
	p = p[16:]
	if offsetVal < 0 || offsetVal > math.MaxInt32 || limitVal > math.MaxInt32 {
		return nil, errBadRequest
	}

	var vecSpec *query.VectorSearchSpec
	var vecMetric collections.VectorMetric
	var vecQueryMode collections.VectorIndexQueryMode
	var vecQuantIdx string
	var vecRerankCand int
	if isVector {
		if len(p) < 2 {
			return nil, errBadRequest
		}
		vecColIdx := le.Uint16(p[:2])
		p = p[2:]
		metricStr, rest, rerr := readU16Str(p)
		if rerr != nil {
			return nil, rerr
		}
		p = rest
		if len(p) < 8 {
			return nil, errBadRequest
		}
		topKU32 := le.Uint32(p[:4])
		dimU32 := le.Uint32(p[4:8])
		p = p[8:]
		if dimU32 == 0 || dimU32 != entry.spec.VectorDim || uint64(dimU32)*4 > uint64(len(p)) || topKU32 > math.MaxInt32 {
			return nil, errBadRequest
		}
		topK := int(topKU32)
		dim := int(dimU32)
		if int(vecColIdx) >= len(entry.spec.Columns) || entry.spec.Columns[vecColIdx].Name != entry.spec.VectorCol {
			return nil, errors.New("ERR_UNSUPPORTED: vector search column does not match table vector_col")
		}
		if entry.vectorIndexName == "" {
			return nil, errors.New("ERR_UNSUPPORTED: table has no vector index")
		}
		m, _, merr := parseVectorMetricOpt(metricStr)
		if merr != nil {
			return nil, merr
		}
		if m != entry.vectorMetric {
			return nil, fmt.Errorf("ERR_UNSUPPORTED: query vector metric %q does not match index metric %q", m, entry.vectorMetric)
		}
		vecMetric = m
		qvec := make([]float32, dim)
		var normSq float64
		for k := 0; k < dim; k++ {
			f := math.Float32frombits(le.Uint32(p[:4]))
			if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
				return nil, errors.New("treedb_vector_distance: vector elements must be finite")
			}
			qvec[k] = f
			normSq += float64(f) * float64(f)
			p = p[4:]
		}
		if vecMetric == collections.VectorMetricCosine && normSq == 0 {
			return nil, errors.New("treedb_vector_distance: cosine vectors cannot have zero magnitude")
		}
		if topK <= 0 {
			topK = 10
		}
		var rtMode, rtQIdx string
		var rtRerank uint32
		if len(p) > 0 {
			var rerr error
			rtMode, p, rerr = readU16Str(p)
			if rerr != nil {
				return nil, rerr
			}
			rtQIdx, p, rerr = readU16Str(p)
			if rerr != nil || len(p) != 4 {
				return nil, errBadRequest
			}
			rtRerank = le.Uint32(p[:4])
			p = p[4:]
		}
		var qmErr error
		vecQueryMode, vecQuantIdx, vecRerankCand, qmErr = resolveVectorQueryModeOptions(entry.spec, rtMode, rtQIdx, rtRerank, topK)
		if qmErr != nil {
			return nil, qmErr
		}
		vecSpec = &query.VectorSearchSpec{
			IndexName:                 entry.vectorIndexName,
			Query:                     qvec,
			TopK:                      topK,
			QueryMode:                 vecQueryMode,
			QuantizedIndexName:        vecQuantIdx,
			QuantizedRerankCandidates: vecRerankCand,
		}
	} else if len(p) != 0 {
		return nil, errBadRequest
	}

	plan := query.QueryPlan{
		CollectionName: entry.spec.Store,
		Filter:         filterExpr,
		VectorSearch:   vecSpec,
		OrderBy:        orders,
		Offset:         int(offsetVal),
	}
	if limitVal >= 0 {
		plan.Limit = int(limitVal)
	}

	// Track output remapping for GROUP BY (query puts Keys first, Aggs second).
	var aggOutOrder []int
	if isAgg {
		var keys []query.NamedExpr
		var aggs []query.AggSpec
		keyIndexBySpec := make([]int, len(aggSpecs))
		aggIndexBySpec := make([]int, len(aggSpecs))
		for i, sp := range aggSpecs {
			keyIndexBySpec[i] = -1
			aggIndexBySpec[i] = -1
			if sp.op == collAggGroupKey {
				fpath, ferr := fieldPathForCol(entry.spec, sp.colIdx, sp.jsonPath)
				if ferr != nil {
					return nil, ferr
				}
				keyIndexBySpec[i] = len(keys)
				keys = append(keys, query.NamedExpr{Name: fpath, Expr: query.Field(fpath)})
			} else {
				var qop query.AggOp
				switch sp.op {
				case collAggCountStar:
					qop = query.AggCountStar
				case collAggCount:
					qop = query.AggCount
				case collAggSum:
					qop = query.AggSum
				case collAggMin:
					qop = query.AggMin
				case collAggMax:
					qop = query.AggMax
				case collAggAvg:
					qop = query.AggAvg
				default:
					return nil, errBadRequest
				}
				var expr *query.Expr
				if qop != query.AggCountStar {
					fpath, ferr := fieldPathForCol(entry.spec, sp.colIdx, sp.jsonPath)
					if ferr != nil {
						return nil, ferr
					}
					expr = query.Field(fpath)
				}
				aggIndexBySpec[i] = len(aggs)
				aggs = append(aggs, query.AggSpec{
					Name: fmt.Sprintf("agg_%d", i),
					Op:   qop,
					Expr: expr,
				})
			}
		}
		plan.GroupBy = &query.GroupBySpec{Keys: keys, Aggs: aggs}
		aggOutOrder = make([]int, len(aggSpecs))
		for i := range aggSpecs {
			if keyIndexBySpec[i] >= 0 {
				aggOutOrder[i] = keyIndexBySpec[i]
			} else {
				aggOutOrder[i] = len(keys) + aggIndexBySpec[i]
			}
		}
	} else {
		postProj := make([]query.NamedExpr, len(projCols))
		for i, ci := range projCols {
			if ci == collColScore {
				postProj[i] = query.NamedExpr{Name: "_score", Expr: query.Field("_score")}
			} else {
				cname := entry.spec.Columns[ci].Name
				postProj[i] = query.NamedExpr{Name: cname, Expr: query.Field(cname)}
			}
		}
		plan.PostProject = postProj
	}

	exactIntSum := false
	for _, ot := range outTypes {
		if ot == colTypeNumericText {
			exactIntSum = true
			break
		}
	}
	qOpts := query.QueryOptions{
		NullSemantics:  query.NullSemanticsSQL,
		MaxMemoryBytes: collMaxQueryMemoryBytes,
		MaxResultBytes: collMaxQueryResultBytes,
		// Parallel workers enabled (<=0 defaults to runtime.GOMAXPROCS(0); #6223 fixed).
		Workers:           0,
		ExactIntSumString: exactIntSum,
	}
	cp, err := query.Compile(entry.col, cs.owner.colMgr, plan, qOpts)
	if err != nil {
		return nil, fmt.Errorf("ERR_UNSUPPORTED: %w", err)
	}
	explain := cp.Explain()
	routeName := mapRouteName(explain.Route, isAgg, isVector, filterExpr != nil)

	// Return routeName first.
	out = le.AppendUint16(out, uint16(len(routeName)))
	out = append(out, routeName...)
	if explainOnly {
		return out, nil
	}

	ctx := context.Background()
	var resultRows [][]collCell

	entry.mu.RLock()
	rlocked := true
	defer func() {
		if rlocked {
			entry.mu.RUnlock()
		}
	}()

	var pinned *pinnedReadEntry
	var observedVer uint64
	if explicit {
		cs.explicitTxn = true
		if pr, ok := cs.pinnedReads[entry.spec.Store]; ok {
			if entry.version.Load() != pr.pinnedVersion {
				return nil, errors.New("ERR_UNSUPPORTED: concurrent write invalidated pinned collection scan snapshot")
			}
			pinned = pr
		} else {
			pr, err := cs.ensurePinnedReadLocked(entry)
			if err != nil {
				return nil, err
			}
			pinned = pr
		}
		observedVer = pinned.pinnedVersion
	} else {
		observedVer = entry.version.Load()
	}
	if err := cs.recordReadVersionLocked(entry.spec.Store, observedVer); err != nil {
		return nil, err
	}

	// Incremental page-by-page streaming path for unfiltered full scans without
	// ORDER BY / GROUP BY / Vector / ColumnSidecar / CoveringIndex. Avoids
	// materializing multi-GiB tables (e.g. 500k x 4 KiB) in RAM.
	if !isAgg && !isVector && filterExpr == nil && len(orders) == 0 && offsetVal == 0 &&
		explain.Route == query.RouteParallelProjectedScan {
		if limitVal == 0 {
			entry.mu.RUnlock()
			rlocked = false
			out = le.AppendUint64(out, 0)
			out = le.AppendUint32(out, 1<<31)
			return out, nil
		}
		_, hasStagedFull := cs.staged[entry.spec.Store]
		allPhysFull := true
		for _, ci := range projCols {
			if int(ci) >= len(entry.spec.Columns) {
				allPhysFull = false
				break
			}
		}
		if !hasStagedFull && entry.useRowAPI && allPhysFull && canStreamProjectTypes(outTypes) {
			projFields := make([]string, len(projCols))
			for i, ci := range projCols {
				projFields[i] = escapeTemplatePatchPath(entry.spec.Columns[ci].Name)
			}
			if proj, perr := entry.col.NewRowFieldProjector(projFields, collections.RowFieldProjectorOptions{}); perr == nil {
				pkCur, _ := entry.col.OpenPrimaryKeyRangeCursor(collections.PrimaryKeyRangeScanOptions{})
				cs.nextCursor++
				cid := cs.nextCursor
				cur := &collCursor{
					id:             cid,
					outTypes:       outTypes,
					active:         true,
					stream:         true,
					streamMode:     collStreamPKRange,
					entry:          entry,
					projCols:       projCols,
					pkCursor:       pkCur,
					proj:           proj,
					projVals:       make([]collections.ProjectedScalar, len(projCols)),
					limitRemaining: limitVal,
					pinnedVersion:  observedVer,
					explicit:       explicit,
				}
				cs.cursors[cid] = cur
				cidPos := len(out)
				out = le.AppendUint64(out, cid)
				out, terminal, serr := cs.encodeStreamPKRangePageLocked(out, cur)
				entry.mu.RUnlock()
				rlocked = false
				if serr != nil {
					cur.close()
					delete(cs.cursors, cid)
					return nil, serr
				}
				if terminal {
					le.PutUint64(out[cidPos:cidPos+8], 0)
					cur.close()
					delete(cs.cursors, cid)
				}
				return out, nil
			}
		}
		cs.nextCursor++
		cid := cs.nextCursor
		cur := &collCursor{
			id:             cid,
			outTypes:       outTypes,
			active:         true,
			stream:         true,
			entry:          entry,
			projCols:       projCols,
			limitRemaining: limitVal,
			pinnedVersion:  observedVer,
		}
		cs.cursors[cid] = cur
		cidPos := len(out)
		out = le.AppendUint64(out, cid)
		out, terminal, perr := cs.encodeStreamCursorPageLocked(out, cur)
		entry.mu.RUnlock()
		rlocked = false
		if perr != nil {
			delete(cs.cursors, cid)
			return nil, perr
		}
		if terminal {
			le.PutUint64(out[cidPos:cidPos+8], 0)
			cur.close()
			delete(cs.cursors, cid)
		}
		return out, nil
	}

	// Zero-copy streaming cursor for EngineRow RoutePrimaryKeyRange and RouteIndexedRowScan:
	// streams borrowed TD1D rows directly into IPC wire frames via RowFieldProjector,
	// eliminating intermediate []query.Row / [][]collCell / bytes.Clone copies.
	_, hasStagedStore := cs.staged[entry.spec.Store]
	allPhysicalProj := true
	for _, ci := range projCols {
		if int(ci) >= len(entry.spec.Columns) {
			allPhysicalProj = false
			break
		}
	}
	if !isAgg && !isVector && !hasStagedStore && offsetVal == 0 && entry.useRowAPI && allPhysicalProj && canStreamProjectTypes(outTypes) {
		// 4a. RoutePrimaryKeyRange (int8/int4 PK bounds, no non-PK predicates, natural ascending or no ORDER BY)
		if explain.Route == query.RoutePrimaryKeyRange && len(wirePreds) > 0 &&
			(pkCol.Type == colTypeInt8 || pkCol.Type == colTypeInt4) &&
			(len(orders) == 0 || (len(orders) == 1 && orders[0].Field == "_id" && !orders[0].Desc)) {
			allPK := true
			pkPreds := make([]struct {
				op  byte
				i64 int64
			}, 0, len(wirePreds))
			for _, wp := range wirePreds {
				if wp.colIdx != entry.spec.PKIdx || wp.jpath != "" || wp.litType != collLitInt64 ||
					(wp.op != collPredEq && wp.op != collPredLt && wp.op != collPredLte && wp.op != collPredGt && wp.op != collPredGte) {
					allPK = false
					break
				}
				pkPreds = append(pkPreds, struct {
					op  byte
					i64 int64
				}{op: wp.op, i64: wp.i64})
			}
			if allPK {
				startID, endID, emptyRange := computeIntPKRangeBounds(pkPreds)
				if emptyRange || limitVal == 0 {
					entry.mu.RUnlock()
					rlocked = false
					out = le.AppendUint64(out, 0)
					out = le.AppendUint32(out, 1<<31)
					return out, nil
				}
				projFields := make([]string, len(projCols))
				for i, ci := range projCols {
					projFields[i] = escapeTemplatePatchPath(entry.spec.Columns[ci].Name)
				}
				proj, perr := entry.col.NewRowFieldProjector(projFields, collections.RowFieldProjectorOptions{})
				if perr == nil {
					pkCur, _ := entry.col.OpenPrimaryKeyRangeCursor(collections.PrimaryKeyRangeScanOptions{
						Start:          startID,
						HasStart:       len(startID) > 0,
						StartInclusive: true,
						End:            endID,
						HasEnd:         len(endID) > 0,
						EndInclusive:   false,
					})
					cs.nextCursor++
					cid := cs.nextCursor
					cur := &collCursor{
						id:             cid,
						outTypes:       outTypes,
						active:         true,
						stream:         true,
						streamMode:     collStreamPKRange,
						entry:          entry,
						projCols:       projCols,
						nextStartID:    startID,
						endID:          endID,
						pkCursor:       pkCur,
						proj:           proj,
						projVals:       make([]collections.ProjectedScalar, len(projCols)),
						limitRemaining: limitVal,
						pinnedVersion:  observedVer,
						explicit:       explicit,
					}
					cs.cursors[cid] = cur
					cidPos := len(out)
					out = le.AppendUint64(out, cid)
					out, terminal, serr := cs.encodeStreamPKRangePageLocked(out, cur)
					entry.mu.RUnlock()
					rlocked = false
					if serr != nil {
						cur.close()
						delete(cs.cursors, cid)
						return nil, serr
					}
					if terminal {
						le.PutUint64(out[cidPos:cidPos+8], 0)
						cur.close()
						delete(cs.cursors, cid)
					}
					return out, nil
				}
			}
		}

		// 4b. RouteIndexedRowScan (single equality predicate on indexed column, no ORDER BY or ORDER BY int PK ASC)
		idxOrderOK := len(orders) == 0 ||
			(len(orders) == 1 && (orders[0].Field == "_id" || orders[0].Field == pkCol.Name) && !orders[0].Desc &&
				(pkCol.Type == colTypeInt8 || pkCol.Type == colTypeInt4))
		routeOK := explain.Route == query.RouteIndexedRowScan || explain.Route == query.RouteLateMaterializedTopN
		if routeOK && idxOrderOK && len(wirePreds) == 1 &&
			wirePreds[0].jpath == "" && wirePreds[0].op == collPredEq &&
			(explain.Route == query.RouteLateMaterializedTopN || len(explain.PushedPredicates) == 1) {
			wp := wirePreds[0]
			colName := entry.spec.Columns[wp.colIdx].Name
			var idxName string
			colType := entry.spec.Columns[wp.colIdx].Type
			for _, idxDef := range entry.col.Meta().Indexes {
				if idxDef.Field == colName && len(idxDef.Components) <= 1 && !idxDef.Sparse && idxDef.PartialFilter == nil {
					exact := (idxDef.ValueType == collections.IndexValueInt64 && (colType == colTypeInt8 || colType == colTypeInt4) && wp.litType == collLitInt64) ||
						(idxDef.ValueType == collections.IndexValueBool && colType == colTypeBool && wp.litType == collLitBool) ||
						(idxDef.ValueType == collections.IndexValueString && colType == colTypeText && wp.litType == collLitText)
					if exact {
						idxName = idxDef.Name
						break
					}
				}
			}
			if idxName != "" {
				var fv any
				fvOK := true
				switch wp.litType {
				case collLitInt64:
					fv = wp.i64
				case collLitFloat64:
					fv = wp.f64
				case collLitBool:
					fv = wp.b
				case collLitText:
					fv = wp.str
				default:
					fvOK = false
				}
				if fvOK {
					if limitVal == 0 {
						entry.mu.RUnlock()
						rlocked = false
						out = le.AppendUint64(out, 0)
						out = le.AppendUint32(out, 1<<31)
						return out, nil
					}
					var rv *collections.CollectionReadView
					var ownedRV *collections.CollectionReadView
					var verr error
					if explicit {
						var pr *pinnedReadEntry
						pr, verr = cs.ensurePinnedReadLocked(entry)
						if verr == nil {
							rv = pr.view
						}
					} else {
						ownedRV, verr = entry.col.OpenCollectionReadView()
						rv = ownedRV
					}
					if verr == nil && rv != nil {
						limitCap := 0
						if limitVal > 0 && limitVal <= math.MaxInt {
							limitCap = int(limitVal)
						}
						var docIDs [][]byte
						if limitCap > 0 && limitCap <= 4096 {
							docIDs = make([][]byte, 0, limitCap)
						}
						_, ierr := rv.VisitIndexRangeIDs(idxName, collections.IndexRangeOptions{
							Lower: collections.IndexRangeBound{Value: fv, Inclusive: true},
							Upper: collections.IndexRangeBound{Value: fv, Inclusive: true},
							Limit: limitCap,
						}, func(id []byte) (bool, error) {
							docIDs = append(docIDs, bytes.Clone(id))
							return true, nil
						})
						if ierr == nil {
							if len(docIDs) == 0 {
								if ownedRV != nil {
									_ = ownedRV.Close()
								}
								entry.mu.RUnlock()
								rlocked = false
								out = le.AppendUint64(out, 0)
								out = le.AppendUint32(out, 1<<31)
								return out, nil
							}
							projFields := make([]string, len(projCols))
							for i, ci := range projCols {
								projFields[i] = escapeTemplatePatchPath(entry.spec.Columns[ci].Name)
							}
							proj, perr := entry.col.NewRowFieldProjector(projFields, collections.RowFieldProjectorOptions{})
							if perr == nil {
								cs.nextCursor++
								cid := cs.nextCursor
								cur := &collCursor{
									id:             cid,
									outTypes:       outTypes,
									active:         true,
									stream:         true,
									streamMode:     collStreamDocIDs,
									entry:          entry,
									projCols:       projCols,
									docIDs:         docIDs,
									docBuf:         make([]byte, 0, 4608),
									readView:       ownedRV,
									proj:           proj,
									projVals:       make([]collections.ProjectedScalar, len(projCols)),
									limitRemaining: limitVal,
									pinnedVersion:  observedVer,
									explicit:       explicit,
								}
								cs.cursors[cid] = cur
								cidPos := len(out)
								out = le.AppendUint64(out, cid)
								out, terminal, serr := cs.encodeStreamDocIDsPageLocked(out, cur)
								entry.mu.RUnlock()
								rlocked = false
								if serr != nil {
									cur.close()
									delete(cs.cursors, cid)
									return nil, serr
								}
								if terminal {
									le.PutUint64(out[cidPos:cidPos+8], 0)
									cur.close()
									delete(cs.cursors, cid)
								}
								return out, nil
							}
						}
						if ownedRV != nil {
							_ = ownedRV.Close()
						}
					}
				}
			}
		}
	}

	rebuildVectorIndexUnderLock := func() error {
		entry.mu.RUnlock()
		rlocked = false
		var rberr error
		func() {
			entry.mu.Lock()
			defer entry.mu.Unlock()
			rberr = rebuildEntryVectorIndexLocked(ctx, entry)
		}()
		entry.mu.RLock()
		rlocked = true
		if rberr != nil {
			return rberr
		}
		if explicit && pinned != nil && entry.version.Load() != pinned.pinnedVersion {
			return errors.New("ERR_UNSUPPORTED: concurrent write invalidated pinned collection scan snapshot")
		}
		if !explicit {
			if err := cs.recordReadVersionLocked(entry.spec.Store, entry.version.Load()); err != nil {
				return err
			}
		}
		return nil
	}

	// Fast path for steady-state vector ANN (both unfiltered and filtered):
	// Reuse a cached VectorIndexSearcher on collEntry to avoid re-opening and
	// CRC32-verifying the HNSW search pack on every query. For filtered ANN,
	// over-fetch global top-M candidates without loading the vector column
	// (ExcludePaths: [vector_col]) and filter in score order; if < topK match
	// (very low selectivity), fall back seamlessly to SearchVectorIndexFiltered.
	vecFastDone := false
	if isVector && !isAgg && !explicit && !hasStagedStore && len(orders) == 0 && offsetVal == 0 && vecSpec != nil {
		vecColIdx := vecColIndexByName(entry.spec, entry.spec.VectorCol)
		canEvalPreds := true
		for _, wp := range wirePreds {
			if wp.jpath != "" || int(wp.colIdx) == vecColIdx || int(wp.colIdx) >= len(entry.spec.Columns) {
				canEvalPreds = false
				break
			}
			ct := entry.spec.Columns[wp.colIdx].Type
			if ct != colTypeInt8 && ct != colTypeInt4 && ct != colTypeFloat8 && ct != colTypeBool && ct != colTypeText {
				canEvalPreds = false
				break
			}
		}
		if canEvalPreds {
			searcher, searcherVer, serr := entry.acquireVectorSearcherUnderRLock()
			if serr == nil && searcher != nil {
				var fastLimitErr error
				func() {
					defer entry.releaseVectorSearcher(searcher, searcherVer)
					projNeedsVec := false
					projNeedsNonPK := false
					for _, ci := range projCols {
						if ci == collColScore || ci == entry.spec.PKIdx {
							continue
						}
						projNeedsNonPK = true
						if int(ci) == vecColIdx {
							projNeedsVec = true
						}
					}
					if len(wirePreds) > 0 {
						if ordFilter, ok := entry.getOrEvalVecOrdinalFilterUnderRLock(ctx, searcher, wirePreds); ok {
							if ordFilter.EligibleCount() == 0 {
								resultRows = nil
								vecFastDone = true
								return
							}
							sfEfSearch := entry.vectorDefaultEfSearch()
							if vecQueryMode == collections.VectorIndexQueryModeQuantizedRerank && vecRerankCand > sfEfSearch {
								sfEfSearch = vecRerankCand
							}
							exactMaxDocs := 32768
							vResp, verr := searcher.SearchFiltered(ctx, collections.VectorIndexSearcherSearchOptions{
								Query:                     vecSpec.Query,
								TopK:                      vecSpec.TopK,
								EfSearch:                  sfEfSearch,
								ExactFilterMaxDocs:        exactMaxDocs,
								IncludeDocuments:          false,
								StatsMode:                 collections.VectorIndexSearchStatsModeMinimal,
								QueryMode:                 vecQueryMode,
								QuantizedIndexName:        vecQuantIdx,
								QuantizedRerankCandidates: vecRerankCand,
							}, ordFilter)
							if verr == nil {
								slices.SortFunc(vResp.Results, func(a, b collections.VectorIndexSearchResult) int {
									if a.Score > b.Score {
										return -1
									}
									if a.Score < b.Score {
										return 1
									}
									return bytes.Compare(a.ID, b.ID)
								})
								matches := make([][]collCell, 0, len(vResp.Results))
								var fastResultBytes int64
								fastErr := error(nil)
								for _, hit := range vResp.Results {
									var cells []collCell
									if projNeedsNonPK {
										rawDoc, gerr := entry.col.Get(hit.ID)
										if gerr != nil {
											fastErr = gerr
											break
										}
										cells, fastErr = cs.decodeStoredDocumentForEntry(entry, rawDoc)
										if fastErr != nil {
											break
										}
									}
									row := make([]collCell, len(projCols))
									for i, ci := range projCols {
										if ci == collColScore {
											row[i] = collCell{f64: vectorScoreToDistance(hit.Score, vecMetric)}
										} else if !projNeedsNonPK && ci == entry.spec.PKIdx {
											pkCell, perr := decodePKBytes(pkCol.Type, hit.ID)
											if perr != nil {
												fastErr = perr
												break
											}
											row[i] = pkCell
										} else {
											row[i] = cells[ci]
										}
									}
									if fastErr != nil {
										break
									}
									rowBytes := int64(len(row)) * 32
									for _, cell := range row {
										rowBytes += int64(len(cell.str) + len(cell.raw) + len(cell.vec)*4)
									}
									fastResultBytes += rowBytes
									if collMaxQueryResultBytes > 0 && fastResultBytes > collMaxQueryResultBytes {
										fastLimitErr = fmt.Errorf("ERR_QUERY_LIMIT: query result exceeded %d byte limit", collMaxQueryResultBytes)
										return
									}
									matches = append(matches, row)
								}
								if fastErr == nil {
									resultRows = matches
									vecFastDone = true
									return
								}
							}
						}
					}

					searchTopK := vecSpec.TopK
					efSearch := 0
					incDocs := projNeedsNonPK
					var docFetchOpts collections.DocumentFetchOptions
					if len(wirePreds) > 0 {
						searchTopK = vecSpec.TopK * 24
						if searchTopK < 256 {
							searchTopK = 256
						}
						if searchTopK > 512 {
							searchTopK = 512
						}
						efSearch = searchTopK * 4
						if efSearch > 1280 {
							efSearch = 1280
						}
						incDocs = true
						docFetchOpts = collections.DocumentFetchOptions{ExcludePaths: []string{entry.spec.VectorCol}}
					} else if incDocs && !projNeedsVec {
						docFetchOpts = collections.DocumentFetchOptions{ExcludePaths: []string{entry.spec.VectorCol}}
					}
					rerankForSearch := vecRerankCand
					if vecQueryMode == collections.VectorIndexQueryModeQuantizedRerank && rerankForSearch > 0 {
						if rerankForSearch < searchTopK {
							rerankForSearch = searchTopK
						}
						efBase := efSearch
						if efBase <= 0 {
							efBase = entry.vectorDefaultEfSearch()
						}
						if efBase < rerankForSearch {
							efBase = rerankForSearch
						}
						if efBase > efSearch {
							efSearch = efBase
						}
					}
					vResp, verr := searcher.Search(collections.VectorIndexSearcherSearchOptions{
						Query:                     vecSpec.Query,
						TopK:                      searchTopK,
						EfSearch:                  efSearch,
						IncludeDocuments:          incDocs,
						DocumentFetchOptions:      docFetchOpts,
						StatsMode:                 collections.VectorIndexSearchStatsModeMinimal,
						QueryMode:                 vecQueryMode,
						QuantizedIndexName:        vecQuantIdx,
						QuantizedRerankCandidates: rerankForSearch,
					})
					if verr == nil {
						slices.SortFunc(vResp.Results, func(a, b collections.VectorIndexSearchResult) int {
							if a.Score > b.Score {
								return -1
							}
							if a.Score < b.Score {
								return 1
							}
							return bytes.Compare(a.ID, b.ID)
						})
						matches := make([][]collCell, 0, min(vecSpec.TopK, len(vResp.Results)))
						var fastResultBytes int64
						fastErr := error(nil)
						for _, hit := range vResp.Results {
							var cells []collCell
							if incDocs {
								var derr error
								cells, derr = cs.decodeStoredDocumentForEntry(entry, hit.Document)
								if derr != nil {
									fastErr = derr
									break
								}
							}
							if len(wirePreds) > 0 {
								ok := true
								for _, wp := range wirePreds {
									if !evalWirePredCell(entry.spec.Columns[wp.colIdx].Type, cells[wp.colIdx], wp.op, wp.litType, wp.i64, wp.f64, wp.b, wp.str) {
										ok = false
										break
									}
								}
								if !ok {
									continue
								}
							}
							if projNeedsVec && len(docFetchOpts.ExcludePaths) > 0 {
								rawFull, gerr := entry.col.Get(hit.ID)
								if gerr != nil {
									fastErr = gerr
									break
								}
								cells, fastErr = cs.decodeStoredDocumentForEntry(entry, rawFull)
								if fastErr != nil {
									break
								}
							}
							row := make([]collCell, len(projCols))
							for i, ci := range projCols {
								if ci == collColScore {
									row[i] = collCell{f64: vectorScoreToDistance(hit.Score, vecMetric)}
								} else if !incDocs && ci == entry.spec.PKIdx {
									pkCell, perr := decodePKBytes(pkCol.Type, hit.ID)
									if perr != nil {
										fastErr = perr
										break
									}
									row[i] = pkCell
								} else {
									row[i] = cells[ci]
								}
							}
							if fastErr != nil {
								break
							}
							rowBytes := int64(len(row)) * 32
							for _, cell := range row {
								rowBytes += int64(len(cell.str) + len(cell.raw) + len(cell.vec)*4)
							}
							fastResultBytes += rowBytes
							if collMaxQueryResultBytes > 0 && fastResultBytes > collMaxQueryResultBytes {
								fastLimitErr = fmt.Errorf("ERR_QUERY_LIMIT: query result exceeded %d byte limit", collMaxQueryResultBytes)
								return
							}
							matches = append(matches, row)
							if len(matches) >= vecSpec.TopK {
								break
							}
						}
						if fastErr == nil && (len(matches) >= vecSpec.TopK || len(vResp.Results) < searchTopK) {
							resultRows = matches
							vecFastDone = true
						}
					}
				}()
				if fastLimitErr != nil {
					return nil, fastLimitErr
				}
			}
		}
	}
	if vecFastDone {
		// Already satisfied by cached VectorIndexSearcher fast path.
	} else if isVector && filterExpr != nil && len(explain.PushedPredicates) < numPreds {
		idPlan := query.QueryPlan{
			CollectionName: entry.spec.Store,
			Filter:         filterExpr,
			PostProject:    []query.NamedExpr{{Name: "_id", Expr: query.Field("_id")}},
		}
		idCP, cerr := query.Compile(entry.col, cs.owner.colMgr, idPlan, qOpts)
		if cerr != nil {
			return nil, cerr
		}
		loadAllowSet := func() (collections.SortedDocIDSet, int, error) {
			idRes, eerr := idCP.Execute(ctx)
			if eerr != nil {
				return collections.SortedDocIDSet{}, 0, mapQueryExecErr(eerr)
			}
			ids := make([][]byte, 0, len(idRes.Rows))
			for _, r := range idRes.Rows {
				if len(r.ID) > 0 {
					ids = append(ids, r.ID)
				} else if len(r.Values) > 0 && !r.Values[0].IsNullOrMissing() {
					ids = append(ids, []byte(r.Values[0].AsString()))
				}
			}
			if len(ids) == 0 {
				return collections.SortedDocIDSet{}, 0, nil
			}
			return collections.NewSortedDocIDSet(ids), len(ids), nil
		}
		preVer := entry.version.Load()
		allowSet, allowN, aerr := loadAllowSet()
		if aerr != nil {
			return nil, aerr
		}
		if allowN > 0 {
			needDocs := false
			for _, ci := range projCols {
				if ci != collColScore && ci != entry.spec.PKIdx {
					needDocs = true
					break
				}
			}
			vecOpts := collections.VectorIndexSearchOptions{
				Context:          ctx,
				IndexName:        entry.vectorIndexName,
				Query:            vecSpec.Query,
				TopK:             vecSpec.TopK,
				IncludeDocuments: needDocs,
			}
			vResp, verr := entry.col.SearchVectorIndexFiltered(ctx, vecOpts, allowSet)
			if verr != nil && errors.Is(verr, collections.ErrVectorIndexSearchUnavailable) {
				if rberr := rebuildVectorIndexUnderLock(); rberr != nil {
					return nil, rberr
				}
				if !explicit && entry.version.Load() != preVer {
					allowSet, allowN, aerr = loadAllowSet()
					if aerr != nil {
						return nil, aerr
					}
				}
				if allowN == 0 {
					vResp = collections.VectorIndexSearchResponse{}
					verr = nil
				} else {
					vResp, verr = entry.col.SearchVectorIndexFiltered(ctx, vecOpts, allowSet)
				}
			}
			if verr != nil {
				return nil, verr
			}
			// SearchVectorIndex returns descending similarity Score (higher = closer).
			// Sort descending by Score (ascending distance), tie-breaking by ID.
			slices.SortFunc(vResp.Results, func(a, b collections.VectorIndexSearchResult) int {
				if a.Score > b.Score {
					return -1
				}
				if a.Score < b.Score {
					return 1
				}
				return bytes.Compare(a.ID, b.ID)
			})
			resultRows = make([][]collCell, 0, len(vResp.Results))
			for _, hit := range vResp.Results {
				var fullCells []collCell
				if needDocs {
					var derr error
					fullCells, derr = cs.decodeStoredDocumentForEntry(entry, hit.Document)
					if derr != nil {
						return nil, derr
					}
				}
				row := make([]collCell, len(projCols))
				for i, ci := range projCols {
					if ci == collColScore {
						row[i] = collCell{f64: vectorScoreToDistance(hit.Score, vecMetric)}
					} else if !needDocs && ci == entry.spec.PKIdx {
						pkCell, perr := decodePKBytes(pkCol.Type, hit.ID)
						if perr != nil {
							return nil, perr
						}
						row[i] = pkCell
					} else {
						row[i] = fullCells[ci]
					}
				}
				resultRows = append(resultRows, row)
			}
		}
	} else {
		res, eerr := cp.Execute(ctx)
		if eerr != nil && isVector && errors.Is(eerr, collections.ErrVectorIndexSearchUnavailable) {
			if rberr := rebuildVectorIndexUnderLock(); rberr != nil {
				return nil, rberr
			}
			res, eerr = cp.Execute(ctx)
		}
		if eerr != nil {
			return nil, mapQueryExecErr(eerr)
		}
		if isAgg && len(plan.GroupBy.Keys) == 0 && len(res.Rows) == 0 {
			row := make([]collCell, len(outTypes))
			for i, sp := range aggSpecs {
				if sp.op == collAggCountStar || sp.op == collAggCount {
					row[i] = collCell{i64: 0}
				} else {
					row[i] = collCell{isNull: true}
				}
			}
			resultRows = [][]collCell{row}
		} else {
			hasJSONBProj := false
			if !isAgg {
				for _, typ := range outTypes {
					if typ == colTypeJSONB {
						hasJSONBProj = true
						break
					}
				}
			}
			var mat *collections.StoredDocumentJSONMaterializer
			var pinnedRawDocs [][]byte
			if hasJSONBProj && len(res.Rows) > 0 {
				if entry.isTemplateV1 && (!entry.useRowAPI || explicit) {
					var merr error
					mat, merr = entry.col.NewStoredDocumentJSONMaterializer()
					if merr != nil {
						return nil, merr
					}
					defer func() { _ = mat.Close() }()
				}
				if explicit && pinned != nil {
					needIDs := make([][]byte, 0, len(res.Rows))
					needIdx := make([]int, 0, len(res.Rows))
					pinnedRawDocs = make([][]byte, len(res.Rows))
					for ri, qr := range res.Rows {
						if len(qr.Document) > 0 {
							pinnedRawDocs[ri] = qr.Document
						} else if len(qr.ID) > 0 {
							needIDs = append(needIDs, qr.ID)
							needIdx = append(needIdx, ri)
						}
					}
					if len(needIDs) > 0 {
						fresp, ferr := pinned.view.FetchDocumentsByID(needIDs, collections.DocumentFetchOptions{})
						if ferr != nil {
							return nil, ferr
						}
						for k, fr := range fresp.Results {
							if fr.Found && k < len(needIdx) {
								pinnedRawDocs[needIdx[k]] = fr.Document
							}
						}
					}
				}
			}

			resultRows = make([][]collCell, len(res.Rows))
			for ri, qr := range res.Rows {
				row := make([]collCell, len(outTypes))
				if isAgg {
					for i := range outTypes {
						srcIdx := aggOutOrder[i]
						if srcIdx >= len(qr.Values) {
							row[i] = collCell{isNull: true}
							continue
						}
						cell, cerr := queryValueToCell(outTypes[i], qr.Values[srcIdx], entry.useRowAPI)
						if cerr != nil {
							return nil, cerr
						}
						if outTypes[i] == colTypeFloat8 && !cell.isNull && (math.IsInf(cell.f64, 0) || math.IsNaN(cell.f64)) {
							return nil, fmt.Errorf("value out of range: overflow")
						}
						row[i] = cell
					}
				} else {
					for i := range outTypes {
						if i >= len(qr.Values) {
							row[i] = collCell{isNull: true}
							continue
						}
						if hasJSONBProj && outTypes[i] == colTypeJSONB && len(qr.ID) > 0 {
							continue
						}
						cell, cerr := queryValueToCell(outTypes[i], qr.Values[i], entry.useRowAPI)
						if cerr != nil {
							return nil, cerr
						}
						if isVector && projCols[i] == collColScore && !cell.isNull {
							cell.f64 = vectorScoreToDistance(cell.f64, vecMetric)
						}
						row[i] = cell
					}
					if hasJSONBProj && len(qr.ID) > 0 {
						if entry.useRowAPI && !explicit {
							vals, ok, gerr := entry.col.GetRow(qr.ID, cs.rowValScratch[:0])
							if gerr != nil {
								return nil, gerr
							}
							cs.rowValScratch = vals[:0]
							for i, typ := range outTypes {
								if typ != colTypeJSONB {
									continue
								}
								ci := projCols[i]
								if ok && int(ci) < len(vals) {
									row[i] = rowValueToCell(entry.spec.Columns[ci], vals[ci])
								} else {
									row[i] = collCell{isNull: true}
								}
							}
						} else {
							var rawDoc []byte
							if explicit && pinnedRawDocs != nil {
								rawDoc = pinnedRawDocs[ri]
							} else if len(qr.Document) > 0 {
								rawDoc = qr.Document
							} else {
								var gerr error
								rawDoc, gerr = entry.col.Get(qr.ID)
								if gerr != nil {
									return nil, gerr
								}
							}
							if len(rawDoc) > 0 {
								jsonDoc := rawDoc
								if len(rawDoc) >= 4 && string(rawDoc[:4]) == "TD1D" && mat != nil {
									var merr error
									jsonDoc, merr = mat.StoredDocumentJSON(rawDoc)
									if merr != nil {
										return nil, merr
									}
								}
								if oerr := overlayRawJSONBCells(jsonDoc, entry, projCols, outTypes, row); oerr != nil {
									return nil, oerr
								}
							}
						}
					}
				}
				resultRows[ri] = row
			}
		}
	}
	entry.mu.RUnlock()
	rlocked = false

	cs.nextCursor++
	cid := cs.nextCursor
	cur := &collCursor{
		id:       cid,
		rows:     resultRows,
		outTypes: outTypes,
		pos:      0,
		active:   true,
	}
	cs.cursors[cid] = cur

	cidPos := len(out)
	out = le.AppendUint64(out, cid)
	out, terminal, perr := cs.encodeCursorPage(out, cur)
	if perr != nil {
		delete(cs.cursors, cid)
		return nil, perr
	}
	if terminal {
		le.PutUint64(out[cidPos:cidPos+8], 0)
		delete(cs.cursors, cid)
	}
	return out, nil
}

func vecColIndexByName(spec fdwTableSpec, name string) int {
	for i, c := range spec.Columns {
		if c.Name == name {
			return i
		}
	}
	return 0
}

func evalWirePredCell(colType byte, cell collCell, op byte, litType byte, li64 int64, lf64 float64, lb bool, lstr string) bool {
	switch op {
	case collPredIsNull:
		return cell.isNull
	case collPredIsNotNull:
		return !cell.isNull
	}
	if cell.isNull {
		return false
	}
	var cmp int
	switch colType {
	case colTypeInt8:
		if litType != collLitInt64 {
			return false
		}
		if cell.i64 < li64 {
			cmp = -1
		} else if cell.i64 > li64 {
			cmp = 1
		}
	case colTypeInt4:
		if litType != collLitInt64 {
			return false
		}
		v := int64(cell.i32)
		if v < li64 {
			cmp = -1
		} else if v > li64 {
			cmp = 1
		}
	case colTypeFloat8:
		var rhs float64
		switch litType {
		case collLitFloat64:
			rhs = lf64
		case collLitInt64:
			rhs = float64(li64)
		default:
			return false
		}
		if cell.f64 < rhs {
			cmp = -1
		} else if cell.f64 > rhs {
			cmp = 1
		}
	case colTypeBool:
		if litType != collLitBool {
			return false
		}
		if cell.b == lb {
			cmp = 0
		} else if !cell.b && lb {
			cmp = -1
		} else {
			cmp = 1
		}
	case colTypeText:
		if litType != collLitText {
			return false
		}
		cmp = strings.Compare(cell.str, lstr)
	default:
		return false
	}
	switch op {
	case collPredEq:
		return cmp == 0
	case collPredNeq:
		return cmp != 0
	case collPredLt:
		return cmp < 0
	case collPredLte:
		return cmp <= 0
	case collPredGt:
		return cmp > 0
	case collPredGte:
		return cmp >= 0
	default:
		return false
	}
}

func rebuildEntryVectorIndexLocked(ctx context.Context, entry *collEntry) error {
	entry.closeVectorSearcherLocked()
	const maxRebuildAttempts = 3
	var rberr error
	for attempt := 0; attempt < maxRebuildAttempts; attempt++ {
		if ferr := entry.col.Flush(); ferr != nil {
			return ferr
		}
		_, rberr = entry.col.RebuildVectorIndex(entry.vectorIndexName)
		if rberr == nil {
			break
		}
		if !strings.Contains(rberr.Error(), "diff=manifest_progress") &&
			!errors.Is(rberr, collections.ErrConcurrentMutation) {
			return rberr
		}
	}
	if rberr != nil {
		return rberr
	}
	// Advance durable fallback root and reclaim superseded pre-rebuild column asset
	// (.tca) segments after RebuildVectorIndex so stale COPY parts do not linger on disk.
	// Retry on ErrColumnAssetGCPlanStale when a concurrent cached-DB flush advances
	// commit_seq during GC reachability planning.
	_ = entry.col.AdvanceColumnAssetDurableFallback(ctx)
	for attempt := 0; attempt < 4; attempt++ {
		_, gcErr := entry.col.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{})
		if gcErr == nil || !errors.Is(gcErr, collections.ErrColumnAssetGCPlanStale) {
			break
		}
	}
	entry.prewarmVectorSearchersLocked()
	return nil
}

func (cs *collSession) handleRebuildVectorIndex(p []byte, out []byte) ([]byte, error) {
	if len(p) != 4 {
		return nil, errBadRequest
	}
	handle := le.Uint32(p[:4])
	entry, err := cs.lookupHandle(handle)
	if err != nil {
		return nil, err
	}
	if entry.vectorIndexName == "" {
		return nil, errors.New("ERR_UNSUPPORTED: table has no vector index")
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if err := rebuildEntryVectorIndexLocked(context.Background(), entry); err != nil {
		return nil, err
	}
	return out, nil
}

func vectorScoreToDistance(score float64, metric collections.VectorMetric) float64 {
	switch metric {
	case collections.VectorMetricCosine:
		d := 1.0 - score
		if d < 0 && d > -1e-7 {
			d = 0
		}
		return d
	case collections.VectorMetricL2:
		d := -score
		if d == 0 {
			d = 0
		}
		return d
	case collections.VectorMetricInnerProduct:
		return -score
	default:
		return score
	}
}

func exactVectorDistance(a, b []float32, metric collections.VectorMetric) (float64, error) {
	if len(a) != len(b) || len(a) == 0 {
		return 0, errors.New("treedb_vector_distance: vector dimension mismatch")
	}
	switch metric {
	case collections.VectorMetricCosine:
		var normA, normB float64
		for i := range a {
			fa := float64(a[i])
			fb := float64(b[i])
			normA += fa * fa
			normB += fb * fb
		}
		if normA == 0 || normB == 0 {
			return 0, errors.New("treedb_vector_distance: cosine vectors cannot have zero magnitude")
		}
		invA := 1.0 / math.Sqrt(normA)
		invB := 1.0 / math.Sqrt(normB)
		var sq float64
		for i := range a {
			d := float64(a[i])*invA - float64(b[i])*invB
			sq += d * d
		}
		return 0.5 * sq, nil
	case collections.VectorMetricL2:
		var sum float64
		for i := range a {
			d := float64(a[i]) - float64(b[i])
			sum += d * d
		}
		return sum, nil
	case collections.VectorMetricInnerProduct:
		var dot float64
		for i := range a {
			dot += float64(a[i]) * float64(b[i])
		}
		return -dot, nil
	default:
		return 0, fmt.Errorf("treedb_vector_distance: unsupported metric %q", metric)
	}
}

func (cs *collSession) encodeStreamCursorPage(out []byte, cur *collCursor) ([]byte, bool, error) {
	cur.entry.mu.RLock()
	defer cur.entry.mu.RUnlock()
	switch cur.streamMode {
	case collStreamPKRange:
		return cs.encodeStreamPKRangePageLocked(out, cur)
	case collStreamDocIDs:
		return cs.encodeStreamDocIDsPageLocked(out, cur)
	case collStreamMultiGet:
		return cs.encodeStreamMultiGetPageLocked(out, cur)
	default:
		return cs.encodeStreamCursorPageLocked(out, cur)
	}
}

func (cs *collSession) encodeStreamPKRangePageLocked(out []byte, cur *collCursor) ([]byte, bool, error) {
	at := len(out)
	out = le.AppendUint32(out, 0)
	const maxPageRows = 512
	const maxPageBytes = 1 << 20
	const maxBodyBytes = maxFrame - frameHeaderLen

	if cur.streamDone || cur.limitRemaining == 0 {
		cur.streamDone = true
		le.PutUint32(out[at:at+4], 1<<31)
		return out, true, nil
	}
	if cur.entry.version.Load() != cur.pinnedVersion {
		return nil, false, errors.New("ERR_CONFLICT: concurrent write invalidated pinned collection scan snapshot")
	}

	pageMax := maxPageRows
	if cur.limitRemaining > 0 && cur.limitRemaining < int64(pageMax) {
		pageMax = int(cur.limitRemaining)
	}

	startLen := len(out)
	n := 0
	if cur.pkCursor != nil {
		var reachedEnd bool
		for n < pageMax && len(out)-startLen < maxPageBytes {
			var doc []byte
			if cur.hasPendingDoc {
				doc = cur.pendingDoc
				cur.hasPendingDoc = false
			} else {
				rec, ok, nerr := cur.pkCursor.Next()
				if nerr != nil {
					return nil, false, nerr
				}
				if !ok {
					reachedEnd = true
					break
				}
				doc = rec.Document
			}
			if len(cur.projCols) > 0 {
				if _, err := cur.proj.Extract(doc, cur.projVals); err != nil {
					return nil, false, err
				}
			}
			prevLen := len(out)
			var ok bool
			out, ok = appendProjectedWireRow(out, cur.outTypes, cur.projVals)
			if !ok {
				return nil, false, errors.New("ERR_UNSUPPORTED: projected value type mismatch on EngineRow stream")
			}
			if len(out) > maxBodyBytes {
				if n > 0 {
					out = out[:prevLen]
					cur.pendingDoc = append(cur.pendingDoc[:0], doc...)
					cur.hasPendingDoc = true
					break
				}
				return nil, false, fmt.Errorf("ERR_FRAME_LIMIT: single result row exceeds maximum IPC frame size (%d bytes)", maxBodyBytes)
			}
			n++
		}
		if cur.limitRemaining > 0 {
			cur.limitRemaining -= int64(n)
		}
		terminal := (reachedEnd && !cur.hasPendingDoc) || cur.limitRemaining == 0
		if terminal {
			cur.streamDone = true
		}
		flags := uint32(n)
		if terminal {
			flags |= 1 << 31
		}
		le.PutUint32(out[at:at+4], flags)
		return out, terminal, nil
	}
	var lastID []byte
	stoppedEarly := false
	var cbErr error
	hasMore, scanErr := cur.entry.col.ScanBorrowedDocumentsRangeFunc(collections.PrimaryKeyRangeScanOptions{
		Start:          cur.nextStartID,
		HasStart:       len(cur.nextStartID) > 0,
		StartInclusive: true,
		End:            cur.endID,
		HasEnd:         len(cur.endID) > 0,
		EndInclusive:   false,
	}, pageMax, func(rec collections.BorrowedDocumentRecord) (bool, error) {
		if len(cur.projCols) > 0 {
			if _, err := cur.proj.Extract(rec.Document, cur.projVals); err != nil {
				cbErr = err
				return false, err
			}
		}
		prevLen := len(out)
		var ok bool
		out, ok = appendProjectedWireRow(out, cur.outTypes, cur.projVals)
		if !ok {
			cbErr = errors.New("ERR_UNSUPPORTED: projected value type mismatch on EngineRow stream")
			return false, cbErr
		}
		if len(out) > maxBodyBytes {
			if n > 0 {
				out = out[:prevLen]
				stoppedEarly = true
				return false, nil
			}
			cbErr = fmt.Errorf("ERR_FRAME_LIMIT: single result row exceeds maximum IPC frame size (%d bytes)", maxBodyBytes)
			return false, cbErr
		}
		n++
		lastID = append(lastID[:0], rec.ID...)
		if len(out)-startLen >= maxPageBytes {
			stoppedEarly = true
			return false, nil
		}
		return true, nil
	})
	if cbErr != nil {
		return nil, false, cbErr
	}
	if scanErr != nil {
		return nil, false, scanErr
	}
	if cur.limitRemaining > 0 {
		cur.limitRemaining -= int64(n)
	}
	terminal := (!hasMore && !stoppedEarly) || n == 0 || cur.limitRemaining == 0
	if !terminal {
		cur.nextStartID = append(lastID, 0)
	} else {
		cur.streamDone = true
	}
	flags := uint32(n)
	if terminal {
		flags |= 1 << 31
	}
	le.PutUint32(out[at:at+4], flags)
	return out, terminal, nil
}

func (cs *collSession) encodeStreamDocIDsPageLocked(out []byte, cur *collCursor) ([]byte, bool, error) {
	at := len(out)
	out = le.AppendUint32(out, 0)
	const maxPageRows = 512
	const maxPageBytes = 1 << 20
	const maxBodyBytes = maxFrame - frameHeaderLen

	if cur.streamDone || cur.limitRemaining == 0 || cur.docIDPos >= len(cur.docIDs) {
		cur.streamDone = true
		le.PutUint32(out[at:at+4], 1<<31)
		return out, true, nil
	}
	view := cur.readView
	if cur.explicit {
		pr, perr := cs.ensurePinnedReadLocked(cur.entry)
		if perr != nil {
			return nil, false, perr
		}
		view = pr.view
	}
	if view == nil && cur.entry.version.Load() != cur.pinnedVersion {
		return nil, false, errors.New("ERR_CONFLICT: concurrent write invalidated pinned collection scan snapshot")
	}

	const fetchChunk = 256
	startLen := len(out)
	n := 0
	pageFull := false
	for cur.docIDPos < len(cur.docIDs) && n < maxPageRows && len(out)-startLen < maxPageBytes && !pageFull {
		if cur.limitRemaining > 0 && int64(n) >= cur.limitRemaining {
			break
		}
		if view != nil {
			chunkSize := maxPageRows - n
			if chunkSize > fetchChunk {
				chunkSize = fetchChunk
			}
			if cur.limitRemaining > 0 && int64(chunkSize) > cur.limitRemaining-int64(n) {
				chunkSize = int(cur.limitRemaining - int64(n))
			}
			endPos := cur.docIDPos + chunkSize
			if endPos > len(cur.docIDs) {
				endPos = len(cur.docIDs)
			}
			resp, ferr := view.FetchDocumentsByID(cur.docIDs[cur.docIDPos:endPos], collections.DocumentFetchOptions{})
			if ferr != nil {
				return nil, false, ferr
			}
			for _, res := range resp.Results {
				if !res.Found {
					cur.docIDPos++
					continue
				}
				if len(cur.projCols) > 0 {
					if _, err := cur.proj.Extract(res.Document, cur.projVals); err != nil {
						return nil, false, err
					}
				}
				prevLen := len(out)
				var ok bool
				out, ok = appendProjectedWireRow(out, cur.outTypes, cur.projVals)
				if !ok {
					return nil, false, errors.New("ERR_UNSUPPORTED: projected value type mismatch on EngineRow index stream")
				}
				if len(out) > maxBodyBytes {
					if n > 0 {
						out = out[:prevLen]
						pageFull = true
						break
					}
					return nil, false, fmt.Errorf("ERR_FRAME_LIMIT: single result row exceeds maximum IPC frame size (%d bytes)", maxBodyBytes)
				}
				cur.docIDPos++
				n++
				if n >= maxPageRows || len(out)-startLen >= maxPageBytes || (cur.limitRemaining > 0 && int64(n) >= cur.limitRemaining) {
					pageFull = true
					break
				}
			}
			continue
		}
		id := cur.docIDs[cur.docIDPos]
		var found bool
		var gerr error
		cur.docBuf, found, gerr = cur.entry.col.GetInto(id, cur.docBuf[:0])
		if gerr != nil {
			return nil, false, gerr
		}
		if !found {
			cur.docIDPos++
			continue
		}
		if len(cur.projCols) > 0 {
			if _, err := cur.proj.Extract(cur.docBuf, cur.projVals); err != nil {
				return nil, false, err
			}
		}
		prevLen := len(out)
		var ok bool
		out, ok = appendProjectedWireRow(out, cur.outTypes, cur.projVals)
		if !ok {
			return nil, false, errors.New("ERR_UNSUPPORTED: projected value type mismatch on EngineRow index stream")
		}
		if len(out) > maxBodyBytes {
			if n > 0 {
				out = out[:prevLen]
				break
			}
			return nil, false, fmt.Errorf("ERR_FRAME_LIMIT: single result row exceeds maximum IPC frame size (%d bytes)", maxBodyBytes)
		}
		cur.docIDPos++
		n++
	}
	if cur.limitRemaining > 0 {
		cur.limitRemaining -= int64(n)
	}
	terminal := cur.docIDPos >= len(cur.docIDs) || cur.limitRemaining == 0
	if terminal {
		cur.streamDone = true
	}
	flags := uint32(n)
	if terminal {
		flags |= 1 << 31
	}
	le.PutUint32(out[at:at+4], flags)
	return out, terminal, nil
}

func (cs *collSession) encodeStreamCursorPageLocked(out []byte, cur *collCursor) ([]byte, bool, error) {
	at := len(out)
	out = le.AppendUint32(out, 0)
	const maxPageRows = 512
	const maxPageBytes = 1 << 20
	const maxBodyBytes = maxFrame - frameHeaderLen

	if cur.streamDone || cur.limitRemaining == 0 {
		cur.streamDone = true
		le.PutUint32(out[at:at+4], 1<<31)
		return out, true, nil
	}

	pageMax := maxPageRows
	if cur.limitRemaining > 0 && cur.limitRemaining < int64(pageMax) {
		pageMax = int(cur.limitRemaining)
	}

	if cur.entry.version.Load() != cur.pinnedVersion {
		return nil, false, errors.New("ERR_CONFLICT: concurrent write invalidated pinned collection scan snapshot")
	}

	pageDocs := make([]collections.DocumentRecord, 0, min(pageMax, 64))
	rawBytes := 0
	stoppedEarly := false
	hasMore, scanErr := cur.entry.col.ScanDocumentsAfterFunc(cur.afterID, pageMax, func(rec collections.DocumentRecord) (bool, error) {
		pageDocs = append(pageDocs, rec)
		rawBytes += len(rec.Document)
		if rawBytes >= maxPageBytes {
			stoppedEarly = true
			return false, nil
		}
		return true, nil
	})
	if scanErr != nil {
		return nil, false, scanErr
	}

	var mat *collections.StoredDocumentJSONMaterializer
	if len(cur.projCols) > 0 && len(pageDocs) > 0 && cur.entry.isTemplateV1 {
		var merr error
		mat, merr = cur.entry.col.NewStoredDocumentJSONMaterializer()
		if merr != nil {
			return nil, false, merr
		}
		defer func() { _ = mat.Close() }()
	}

	n := 0
	var lastID []byte
	projCells := make([]collCell, len(cur.projCols))
	for _, rec := range pageDocs {
		if len(cur.projCols) > 0 {
			jsonDoc := rec.Document
			if len(rec.Document) >= 4 && string(rec.Document[:4]) == "TD1D" && mat != nil {
				var merr error
				jsonDoc, merr = mat.StoredDocumentJSON(rec.Document)
				if merr != nil {
					return nil, false, merr
				}
			}
			fullCells, derr := decodeJSONToCells(jsonDoc, cur.entry.spec.Columns, cur.entry.useRowAPI)
			if derr != nil {
				return nil, false, derr
			}
			for i, ci := range cur.projCols {
				projCells[i] = fullCells[ci]
			}
		}
		prevLen := len(out)
		out = appendEncodedWireRow(out, cur.outTypes, projCells)
		if len(out) > maxBodyBytes {
			if n > 0 {
				out = out[:prevLen]
				stoppedEarly = true
				break
			}
			return nil, false, fmt.Errorf("ERR_FRAME_LIMIT: single result row exceeds maximum IPC frame size (%d bytes)", maxBodyBytes)
		}
		lastID = rec.ID
		n++
		if cur.limitRemaining > 0 {
			cur.limitRemaining--
		}
	}
	if n > 0 {
		cur.afterID = append(cur.afterID[:0], lastID...)
	}
	terminal := (cur.limitRemaining == 0) || (!hasMore && !stoppedEarly)
	if terminal {
		cur.streamDone = true
	}
	flags := uint32(n)
	if terminal {
		flags |= 1 << 31
	}
	le.PutUint32(out[at:at+4], flags)
	return out, terminal, nil
}

func (cs *collSession) encodeCursorPage(out []byte, cur *collCursor) ([]byte, bool, error) {
	if cur.stream {
		return cs.encodeStreamCursorPage(out, cur)
	}
	at := len(out)
	out = le.AppendUint32(out, 0)
	n := 0
	const maxPageRows = 512
	const maxPageBytes = 1 << 20
	const maxBodyBytes = maxFrame - frameHeaderLen
	startLen := len(out)
	for cur.pos < len(cur.rows) && n < maxPageRows && len(out)-startLen < maxPageBytes {
		prevLen := len(out)
		out = appendEncodedWireRow(out, cur.outTypes, cur.rows[cur.pos])
		if len(out) > maxBodyBytes {
			if n > 0 {
				out = out[:prevLen]
				break
			}
			return nil, false, fmt.Errorf("ERR_FRAME_LIMIT: single result row exceeds maximum IPC frame size (%d bytes)", maxBodyBytes)
		}
		cur.pos++
		n++
	}
	terminal := cur.pos >= len(cur.rows)
	if terminal {
		cur.rows = nil
	}
	flags := uint32(n)
	if terminal {
		flags |= 1 << 31
	}
	le.PutUint32(out[at:at+4], flags)
	return out, terminal, nil
}

func (cs *collSession) handleQueryNext(p []byte, out []byte) ([]byte, error) {
	if len(p) != 8 {
		return nil, errBadRequest
	}
	cid := le.Uint64(p)
	cur, ok := cs.cursors[cid]
	if !ok || !cur.active {
		return nil, errUnknownCursor
	}
	out, terminal, err := cs.encodeCursorPage(out, cur)
	if err != nil {
		cur.close()
		delete(cs.cursors, cid)
		return nil, err
	}
	if terminal {
		cur.close()
		delete(cs.cursors, cid)
	}
	return out, nil
}

func (cs *collSession) handleQueryClose(p []byte, out []byte) ([]byte, error) {
	if len(p) != 8 {
		return nil, errBadRequest
	}
	cid := le.Uint64(p)
	if cur, ok := cs.cursors[cid]; ok {
		cur.close()
		delete(cs.cursors, cid)
	}
	return out, nil
}

func buildTypedBatchInputs(entry *collEntry, ops []stagedMutOp) ([][]byte, []collections.TypedColumnBatch, error) {
	n := len(ops)
	retained := make([][]byte, n)
	subCells := make([]collCell, len(entry.typedRetainedCols))
	for k, op := range ops {
		for dst, srcIdx := range entry.typedRetainedSpecIdxs {
			subCells[dst] = op.cells[srcIdx]
		}
		doc, err := encodeCellsToJSON(entry.typedRetainedCols, subCells)
		if err != nil {
			return nil, nil, err
		}
		retained[k] = doc
	}
	cols := make([]collections.TypedColumnBatch, len(entry.typedCols))
	for ci, b := range entry.typedCols {
		if b.isVec {
			flat := make([]float32, n*b.dims)
			for k, op := range ops {
				cell := op.cells[b.specIdx]
				if cell.isNull || len(cell.vec) != b.dims {
					return nil, nil, fmt.Errorf("ERR_INVALID_VECTOR: vector column %q requires non-null %d-dim float4[]", b.name, b.dims)
				}
				copy(flat[k*b.dims:(k+1)*b.dims], cell.vec)
			}
			cols[ci] = collections.TypedColumnBatch{Name: b.name, Float32VectorsFlat: flat}
		} else {
			strs := make([]string, n)
			for k, op := range ops {
				cell := op.cells[b.specIdx]
				if cell.isNull {
					return nil, nil, fmt.Errorf("ERR_INVALID_VALUE: column %q requires non-null text for cosine_normalized_f32_v1", b.name)
				}
				strs[k] = cell.str
			}
			cols[ci] = collections.TypedColumnBatch{Name: b.name, Strings: strs}
		}
	}
	return retained, cols, nil
}

func insertCellsBatch(entry *collEntry, ids [][]byte, ops []stagedMutOp) error {
	if entry.useTypedBatchAdmission {
		retained, cols, err := buildTypedBatchInputs(entry, ops)
		if err != nil {
			return err
		}
		_, _, err = entry.col.BulkInsertTypedBatch(ids, retained, cols, collections.TypedBulkInsertOptions{
			SkipFinalFlush: true,
		})
		return err
	}
	if entry.useValidatedFloat32Proj && entry.vecColIdx >= 0 && len(ops) > 0 {
		vecIdx := entry.vecColIdx
		wantDim := entry.vecColDims
		canFast := true
		vecs := make([][]float32, len(ops))
		pkIdx := int(entry.spec.PKIdx)
		for k, op := range ops {
			if vecIdx >= len(op.cells) || pkIdx >= len(op.cells) || op.cells[pkIdx].isNull {
				canFast = false
				break
			}
			cell := op.cells[vecIdx]
			if cell.isNull || len(cell.vec) != wantDim {
				canFast = false
				break
			}
			var normSq float64
			for _, f := range cell.vec {
				fv := float64(f)
				if math.IsNaN(fv) || math.IsInf(fv, 0) {
					canFast = false
					break
				}
				normSq += fv * fv
			}
			if !canFast || (entry.vectorMetric == collections.VectorMetricCosine && normSq == 0) {
				canFast = false
				break
			}
			vecs[k] = cell.vec
		}
		if canFast {
			nonVecCols := make([]fdwColumnSpec, 0, len(entry.spec.Columns)-1)
			for i, c := range entry.spec.Columns {
				if i == vecIdx {
					continue
				}
				nonVecCols = append(nonVecCols, c)
			}
			subCells := make([]collCell, len(nonVecCols))
			docs := make([][]byte, len(ops))
			for k, op := range ops {
				dst := 0
				for i := range entry.spec.Columns {
					if i == vecIdx {
						continue
					}
					subCells[dst] = op.cells[i]
					dst++
				}
				doc, err := encodeCellsToJSON(nonVecCols, subCells)
				if err != nil {
					return err
				}
				docs[k] = doc
			}
			_, _, err := entry.col.InsertBatchWithStatsValidatedFloat32Projection(
				ids, docs, entry.spec.VectorCol, entry.vectorMetric, vecs, docs,
			)
			return err
		}
	}
	docs := make([][]byte, len(ops))
	for k, op := range ops {
		doc, err := encodeCellsToJSON(entry.spec.Columns, op.cells)
		if err != nil {
			return err
		}
		docs[k] = doc
	}
	return insertJSONDocs(entry, ids, docs)
}

func insertJSONDocs(entry *collEntry, ids, jsonDocs [][]byte) error {
	if entry.isTemplateV1 {
		var enc collections.TemplateV1Encoder
		encoded := make([][]byte, len(jsonDocs))
		for i, d := range jsonDocs {
			b, err := enc.EncodeDocumentJSON(d)
			if err != nil {
				return err
			}
			encoded[i] = b
		}
		_, err := entry.col.InsertBatchWithTemplateV1Encoder(ids, encoded, &enc)
		return err
	}
	_, err := entry.col.InsertBatch(ids, jsonDocs)
	return err
}
