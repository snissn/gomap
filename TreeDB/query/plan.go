package query

import (
	"errors"

	"github.com/snissn/gomap/TreeDB/collections"
)

const (
	// DefaultMaxMemoryBytes is the default per-query memory budget (64 MiB).
	DefaultMaxMemoryBytes int64 = 64 << 20
)

var (
	// ErrMemoryLimitExceeded is returned when query execution exceeds QueryOptions.MaxMemoryBytes.
	ErrMemoryLimitExceeded = errors.New("query: memory limit exceeded")
	// ErrScanLimitExceeded is returned when query execution exceeds QueryOptions.MaxScanDocs.
	ErrScanLimitExceeded = errors.New("query: scan document limit exceeded")
	// ErrResultSizeExceeded is returned when materialized result bytes exceed QueryOptions.MaxResultBytes.
	ErrResultSizeExceeded = errors.New("query: result size limit exceeded")
	// ErrUnsupportedPlan is returned fail-closed when a QueryPlan cannot be compiled or executed safely.
	ErrUnsupportedPlan = errors.New("query: unsupported plan")
)

// VectorOrdinalFilterCache caches compiled *collections.PreparedVectorOrdinalFilter
// instances across repeated filtered vector ANN queries on the same collection
// state. Implementations must be safe for concurrent use and invalidate entries
// whenever the underlying collection state changes (e.g. via CollectionStateToken).
type VectorOrdinalFilterCache interface {
	GetVectorOrdinalFilter(indexName, filterSignature string) (*collections.PreparedVectorOrdinalFilter, int64, bool)
	PutVectorOrdinalFilter(indexName, filterSignature string, filter *collections.PreparedVectorOrdinalFilter, allowCount int64)
}

// QueryOptions configures query semantics, resource limits, parallelism, and bound parameters.
type QueryOptions struct {
	NullSemantics     NullSemantics
	MaxMemoryBytes    int64 // <= 0 defaults to DefaultMaxMemoryBytes (64 MiB)
	MaxScanDocs       int64 // <= 0 means unlimited
	MaxResultBytes    int64 // <= 0 means unlimited
	Workers           int   // <= 0 defaults to runtime.GOMAXPROCS(0)
	Params            []Value
	ExactIntSumString bool // opt-in: emit exact decimal string instead of lossy float64 when integer SUM overflows int64/uint64
	// OmitRowID skips copying Row.ID into materialized QueryResult rows when
	// callers (such as TreeDB/sql) only consume Row.Values.
	OmitRowID bool
	// SkipOrderByDocIDTieBreak allows columnar scans with ORDER BY to omit
	// decoding physical document IDs when OmitRowID is true and the caller
	// (such as SQL) does not depend on hidden document-ID tie-breaking.
	SkipOrderByDocIDTieBreak bool
	// VectorOrdinalFilterCache optionally caches compiled PreparedVectorOrdinalFilter
	// instances across repeated filtered vector ANN queries.
	VectorOrdinalFilterCache VectorOrdinalFilterCache
	// DisableAggregateMetadata forces pure columnar/row execution by skipping
	// declared collection AggregateMetadata shortcuts (e.g. SET treedb.aggregate_metadata = 'off').
	DisableAggregateMetadata bool
}

func (o QueryOptions) effectiveMaxMemoryBytes() int64 {
	if o.MaxMemoryBytes <= 0 {
		return DefaultMaxMemoryBytes
	}
	return o.MaxMemoryBytes
}

// RouteKind identifies the physical execution route selected by the cost-based planner.
type RouteKind string

const (
	RouteColumnSidecar         RouteKind = "column_sidecar"
	RouteColumnarScan          RouteKind = "columnar_scan"
	RouteCoveringIndex         RouteKind = "covering_index"
	RouteVectorFilteredANN     RouteKind = "vector_filtered_ann"
	RouteTextBM25F             RouteKind = "text_bm25f"
	RouteHybridRRF             RouteKind = "hybrid_rrf"
	RouteLateMaterializedTopN  RouteKind = "late_materialized_topn"
	RoutePrimaryKeyRange       RouteKind = "primary_key_range"
	RouteIndexedRowScan        RouteKind = "indexed_row_scan"
	RouteParallelProjectedScan RouteKind = "parallel_projected_scan"
)

// ExplainPlan exposes the collection engine, selected physical route, and index/predicate pushdowns.
type ExplainPlan struct {
	Engine                collections.CollectionEngine
	Route                 RouteKind
	SelectedIndexes       []string
	PushedPredicates      []string
	Notes                 []string
	AggregateMetadataName string
}

// ExecutionStats reports runtime execution counters for a completed query.
type ExecutionStats struct {
	Route                 RouteKind
	RowsExamined          int64
	PrimaryDocsRead       int64
	FullDocsMaterialized  int64
	IndexCandidates       int64
	GroupsCreated         int64
	MemoryBytesUsed       int64
	PartsTotal            int64
	PartsPruned           int64
	AggregateMetadataUsed bool
}

// CollectionResolver opens foreign collections in the same database for Lookup joins.
type CollectionResolver interface {
	OpenCollection(name string) (*collections.Collection, error)
}

// TextSearchSpec describes a lexical BM25F search stage.
type TextSearchSpec struct {
	IndexName      string
	Query          string
	QueryMode      collections.TextSearchQueryMode
	Operator       collections.TextSearchOperator
	Fuzzy          collections.TextSearchFuzzyMode
	Phrase         *collections.TextSearchPhraseQuery
	TopK           int
	CandidateLimit int
}

// VectorSearchSpec describes a vector ANN search stage.
type VectorSearchSpec struct {
	IndexName                 string
	Query                     []float32
	TopK                      int
	EfSearch                  int
	QueryMode                 collections.VectorIndexQueryMode
	QuantizedIndexName        string
	QuantizedRerankCandidates int
}

// HybridSearchSpec describes a fused text + vector RRF search stage.
type HybridSearchSpec struct {
	Text   *TextSearchSpec
	Vector *VectorSearchSpec
	TopK   int
	Fusion collections.HybridFusionOptions
}

// UnnestSpec describes a streaming array unnest stage ($unwind / UNNEST).
type UnnestSpec struct {
	Path          string
	Alias         string
	IndexAlias    string
	PreserveEmpty bool
}

// JoinKind selects the join output cardinality and shape for Lookup.
type JoinKind uint8

const (
	// JoinLeftArray attaches matched foreign rows as a KindArray of KindObject under LookupSpec.As (MongoDB $lookup).
	JoinLeftArray JoinKind = iota
	// JoinInner expands one output row per matching foreign row and drops unmatched local rows (SQL INNER JOIN).
	JoinInner
	// JoinLeft expands one output row per matching foreign row and emits a null-padded row when unmatched (SQL LEFT JOIN).
	JoinLeft
)

// LookupSpec describes a same-DB equi-join stage against another collection.
type LookupSpec struct {
	ForeignCollection string
	LocalField        string
	ForeignField      string
	As                string
	JoinKind          JoinKind
	// ForeignFields optionally restricts which fields are projected from matched
	// foreign documents. Empty projects the full foreign document as an object.
	ForeignFields []string
}

// NamedExpr pairs an output alias with an expression.
type NamedExpr struct {
	Name string
	Expr *Expr
}

// AggOp selects a GROUP BY aggregation function.
type AggOp uint8

const (
	AggCountStar AggOp = iota + 1
	AggCount
	AggCountDistinct
	AggSum
	AggAvg
	AggMin
	AggMax
	AggFirst
	AggLast
	AggPush
	AggAddToSet
)

// AggSpec describes one aggregate output column in a GroupBy stage.
type AggSpec struct {
	Name string
	Op   AggOp
	Expr *Expr
}

// GroupBySpec describes grouping keys and aggregate specifications.
type GroupBySpec struct {
	Keys []NamedExpr
	Aggs []AggSpec
}

// OrderBySpec describes one sort key. Either Expr or Field may be provided.
type OrderBySpec struct {
	Expr      *Expr
	Field     string
	Desc      bool
	NullsLast bool
}

// QueryPlan is the shared logical IR consumed by both SQL and MongoDB-style
// frontends and compiled by Compile into a cost-based physical execution plan.
type QueryPlan struct {
	CollectionName string
	TextSearch     *TextSearchSpec
	VectorSearch   *VectorSearchSpec
	HybridSearch   *HybridSearchSpec
	Filter         *Expr
	Unnest         *UnnestSpec
	Lookup         *LookupSpec
	PreProject     []NamedExpr
	GroupBy        *GroupBySpec
	Having         *Expr
	PostProject    []NamedExpr
	OrderBy        []OrderBySpec
	Offset         int
	Limit          int
	Distinct       bool
}

// Row represents one output row from query execution.
type Row struct {
	ID       []byte
	Columns  []string
	Values   []Value
	Document []byte
	Score    float64
}

// QueryResult holds materialized query output rows, schema, stats, and explain plan.
type QueryResult struct {
	Columns []string
	Rows    []Row
	Stats   ExecutionStats
	Explain ExplainPlan
}
