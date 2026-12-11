package typedcolumn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/colsimd"
)

// QueryReadyOperatorKind names the shared encoded reductions used by the
// JSONBench q1-q5 and qexpr production cells. These are physical operations,
// not query names or persisted precomputed answers.
type QueryReadyOperatorKind string

const (
	QueryReadyOperatorGroupCount            QueryReadyOperatorKind = "group_count"
	QueryReadyOperatorGroupCountDistinct    QueryReadyOperatorKind = "group_count_distinct"
	QueryReadyOperatorGroupCountAndDistinct QueryReadyOperatorKind = "group_count_and_distinct"
	QueryReadyOperatorHourCount             QueryReadyOperatorKind = "hour_count"
	QueryReadyOperatorGroupHourCount        QueryReadyOperatorKind = "group_hour_count"
	QueryReadyOperatorGroupMinInt64         QueryReadyOperatorKind = "group_min_int64"
	QueryReadyOperatorGroupMaxInt64         QueryReadyOperatorKind = "group_max_int64"
	QueryReadyOperatorGroupSumInt64         QueryReadyOperatorKind = "group_sum_int64"
	QueryReadyOperatorGroupInt64Span        QueryReadyOperatorKind = "group_int64_span"
	QueryReadyOperatorSumSecondOfDaySquare  QueryReadyOperatorKind = "sum_second_of_day_square"
)

var ErrQueryReadyInt64SumOverflow = errors.New("typedcolumn: query-ready int64 sum overflow")

func addCheckedInt64(cur, val int64) (int64, bool) {
	if (val > 0 && cur > math.MaxInt64-val) || (val < 0 && cur < math.MinInt64-val) {
		return 0, false
	}
	return cur + val, true
}

type QueryReadyOperatorOrder string

const (
	QueryReadyOrderInt64Asc  QueryReadyOperatorOrder = "int64_asc"
	QueryReadyOrderInt64Desc QueryReadyOperatorOrder = "int64_desc"
)

// QueryReadyStringPredicate is an equality/IN predicate. One value is
// equality; multiple values are an IN set. Values are translated once into a
// stable execution domain while every part retains its local on-disk codes.
type QueryReadyStringPredicate struct {
	Column string
	Values []string
}

type QueryReadyOperatorRequest struct {
	Kind              QueryReadyOperatorKind
	GroupColumn       string
	ValueColumn       string
	DistinctColumn    string
	Predicates        []QueryReadyStringPredicate
	TopK              int
	Order             QueryReadyOperatorOrder
	SkipEmptyGroupKey bool
}

type QueryReadyOperatorGroup struct {
	Key           string
	Hour          int
	Count         int
	DistinctCount int
	Int64         int64
}

// QueryReadyExecutionStats makes path selection and work placement observable.
// Fallback/materialization counters are deliberately explicit zero-valued
// guardrails for callers and benchmark reports.
type QueryReadyExecutionStats struct {
	EncodedBaseDeltaExecutions        int
	PreparedParts                     int
	BaseParts                         int
	DeltaParts                        int
	RowsCandidate                     int
	RowsVisible                       int
	RowsSuperseded                    int
	RowsDeleted                       int
	RowsScanned                       int
	BaseRowsScanned                   int
	DeltaRowsScanned                  int
	RowsMatched                       int
	GroupsConsidered                  int
	GroupsReturned                    int
	Predicates                        int
	DictionaryDomains                 int
	CodeTranslations                  int
	DecodedBlocks                     int
	DecodedBytes                      int64
	ScratchBytes                      int64
	PreparationNanos                  int64
	BaseScanNanos                     int64
	DeltaMergeNanos                   int64
	PredicateNanos                    int64
	ReductionNanos                    int64
	FusedPredicateReductionExecutions int
	FusedPredicateReductionWorkers    int
	FusedPredicateReductionNanos      int64
	GroupingNanos                     int64
	OrderingTopKNanos                 int64
	MaterializationNanos              int64
	DocumentMaterializations          int
	LegacyScanFallbacks               int
	PrecomputedAnswers                int
	Fallbacks                         int
}

type QueryReadyOperatorResult struct {
	Groups []QueryReadyOperatorGroup
	Stats  QueryReadyExecutionStats
}

type queryReadyExecutionDomain struct {
	values      []string
	persisted   *queryReadyPersistedGlobalDictView
	byPart      [][]int
	emptyGlobal int
}

func (d *queryReadyExecutionDomain) len() int {
	if d.persisted != nil && d.values == nil {
		return d.persisted.numValues
	}
	return len(d.values)
}

func (d *queryReadyExecutionDomain) valueAt(code int) string {
	if d.persisted != nil && d.values == nil {
		return d.persisted.valueAt(code)
	}
	return d.values[code]
}

func (d *queryReadyExecutionDomain) findValue(target string) (int, bool) {
	if d.persisted != nil && d.values == nil {
		return d.persisted.findValue(target)
	}
	for i, v := range d.values {
		if v == target {
			return i, true
		}
	}
	return 0, false
}

type queryReadyExecutionPredicate struct {
	projected int
	domain    queryReadyExecutionDomain
	allowed   []bool
}

// Read-only shared lookup tables for 0-match and single-code byte predicates
// so PrepareQueryReadyOperator avoids allocating a 256-byte table per part.
var (
	emptyAllowed8Table       [256]bool
	singleCodeAllowed8Tables [256][256]bool
)

func init() {
	for code := range singleCodeAllowed8Tables {
		singleCodeAllowed8Tables[code][code] = true
	}
}

type queryReadyExecutionPart struct {
	part        *ColumnPart
	scanner     *ColumnPartScanner
	role        PartRole
	visible     partSetVisibleRows
	values      [][]int64
	nulls       [][]bool
	defaults    [][]bool
	direct      []QueryReadyExecutionColumnView
	predicates  []queryReadyDirectPredicatePart
	decodedRows int
}

type queryReadyDirectPredicatePart struct {
	column       QueryReadyExecutionColumnView
	allowed8     *[256]bool
	emptyAllowed bool
	singleCode   bool
	targetCode   uint8
}

func (p *queryReadyDirectPredicatePart) matches8(row int) bool {
	if len(p.column.absent) != 0 && p.column.absentAtUnchecked(row) {
		return p.emptyAllowed
	}
	return p.allowed8[p.column.values[row]]
}

// QueryReadyOperator is immutable in plan/domain state and reuses bounded
// runner-owned scan/reduction scratch. It is not safe for concurrent use.
type QueryReadyOperator struct {
	request              QueryReadyOperatorRequest
	reader               *QueryReadyBaseDeltaReader
	projected            []string
	projectedByName      map[string]int
	parts                []queryReadyExecutionPart
	domains              map[string]queryReadyExecutionDomain
	predicates           []queryReadyExecutionPredicate
	groupProjected       int
	valueProjected       int
	distinctProjected    int
	groupDomain          queryReadyExecutionDomain
	distinctDomain       queryReadyExecutionDomain
	prepareNanos         int64
	counts               []int
	distinctBits         []uint64
	distinctBitWords     int
	distinctAtomicBits   []atomic.Uint64
	distinctCounts       []int
	useDistinctCounts    bool
	hourCounts           []int
	int64Values          []int64
	int64Max             []int64
	seenBits             []uint64
	maxVisibleRows       int
	matchedRows          []int
	resultGroups         []QueryReadyOperatorGroup
	fusedMin             []atomic.Int64
	fusedMax             []atomic.Int64
	fusedSeen            []atomic.Bool
	fusedWorkerLocal     bool
	fusedWorkerValBuf    []int64
	fusedWorkerMaxBuf    []int64
	fusedWorkerSeenBuf   []uint64
	fusedWorkerErrors    []error
	fusedWorkerRows      []int
	fusedWorkerCodes     []int
	distinctWorkerCounts []int
	distinctWorkerBits   []uint64
}

const (
	queryReadyMaxGroupDistinctCells       = 1024 << 20
	queryReadyMaxFusedParallelWorkerBytes = 32 << 20
	queryReadyDirectMatchBatchSize        = 256
	queryReadyParallelGroupMergeThreshold = 16384
)

var queryReadyMaxDistinctParallelWorkerBytes = int64(32 << 20)

func queryReadyGroupDistinctBitWords(groups, distinct int) (int, error) {
	if groups < 0 || distinct < 0 {
		return 0, fmt.Errorf("typedcolumn: query-ready group-distinct dimensions=%dx%d must be non-negative", groups, distinct)
	}
	if groups == 0 || distinct == 0 {
		return 0, nil
	}
	if distinct > queryReadyMaxGroupDistinctCells/groups {
		return 0, fmt.Errorf("typedcolumn: query-ready group-distinct dimensions=%dx%d exceed cell bound=%d", groups, distinct, queryReadyMaxGroupDistinctCells)
	}
	cells := groups * distinct
	return (cells + 63) / 64, nil
}

func (r *QueryReadyOperator) ensureDistinctBits() {
	if r.distinctBitWords > 0 && len(r.distinctBits) != r.distinctBitWords {
		r.distinctBits = make([]uint64, r.distinctBitWords)
	}
}

// PrepareQueryReadyOperator binds query-shaped predicates and bounded scratch
// to an already-open snapshot-correct base-plus-delta reader. Prepared file
// generations reuse domains built once during explicit open. It never reads
// documents, invokes a legacy collection scan, or persists a final answer.
func PrepareQueryReadyOperator(reader *QueryReadyBaseDeltaReader, request QueryReadyOperatorRequest) (*QueryReadyOperator, error) {
	started := time.Now()
	if reader == nil || reader.reader == nil {
		return nil, errors.New("typedcolumn: query-ready operator requires base-plus-delta reader")
	}
	if err := validateQueryReadyOperatorRequest(request); err != nil {
		return nil, err
	}
	runner := &QueryReadyOperator{
		request: request, reader: reader,
		projectedByName: make(map[string]int), domains: make(map[string]queryReadyExecutionDomain),
		groupProjected: -1, valueProjected: -1, distinctProjected: -1,
	}
	addProjection := func(column string) int {
		if column == "" {
			return -1
		}
		if index, ok := runner.projectedByName[column]; ok {
			return index
		}
		index := len(runner.projected)
		runner.projected = append(runner.projected, column)
		runner.projectedByName[column] = index
		return index
	}
	runner.groupProjected = addProjection(request.GroupColumn)
	runner.valueProjected = addProjection(request.ValueColumn)
	runner.distinctProjected = addProjection(request.DistinctColumn)
	for _, predicate := range request.Predicates {
		addProjection(predicate.Column)
	}

	stringColumns := make(map[string]struct{})
	if request.GroupColumn != "" {
		stringColumns[request.GroupColumn] = struct{}{}
	}
	if request.DistinctColumn != "" {
		stringColumns[request.DistinctColumn] = struct{}{}
	}
	for _, predicate := range request.Predicates {
		stringColumns[predicate.Column] = struct{}{}
	}
	for column := range stringColumns {
		domain, err := buildQueryReadyExecutionDomain(reader, column)
		if err != nil {
			return nil, err
		}
		runner.domains[column] = domain
	}
	if len(request.Predicates) > 0 {
		runner.predicates = make([]queryReadyExecutionPredicate, 0, len(request.Predicates))
		for _, predicate := range request.Predicates {
			domain := runner.domains[predicate.Column]
			allowed := make([]bool, domain.len())
			for _, value := range predicate.Values {
				index, ok := domain.findValue(value)
				if ok {
					allowed[index] = true
				}
			}
			runner.predicates = append(runner.predicates, queryReadyExecutionPredicate{projected: runner.projectedByName[predicate.Column], domain: domain, allowed: allowed})
		}
	}
	if request.GroupColumn != "" {
		runner.groupDomain = runner.domains[request.GroupColumn]
	}
	if request.DistinctColumn != "" {
		runner.distinctDomain = runner.domains[request.DistinctColumn]
	}
	numParts := len(reader.reader.parts)
	numProjected := len(runner.projected)
	numPredicates := len(runner.predicates)
	runner.parts = make([]queryReadyExecutionPart, numParts)
	var directSlab []QueryReadyExecutionColumnView
	if numParts > 0 && numProjected > 0 {
		directSlab = make([]QueryReadyExecutionColumnView, numParts*numProjected)
	}
	var directPredSlab []queryReadyDirectPredicatePart
	if numParts > 0 && numPredicates > 0 {
		directPredSlab = make([]queryReadyDirectPredicatePart, numParts*numPredicates)
	}
	// Non-moving fixed-size chunks for multi-code (>=2 allowed byte codes)
	// lookup tables so pointers stored in directPredicate.allowed8 stay valid
	// without per-part heap allocations or over-allocating on small generations.
	multiChunkSize := min(numParts, 256)
	var multiChunk [][256]bool
	multiChunkPos := 0
	allocMultiAllowed8 := func() *[256]bool {
		if multiChunkPos >= len(multiChunk) {
			chunkLen := multiChunkSize
			if chunkLen < 1 {
				chunkLen = 1
			}
			multiChunk = make([][256]bool, chunkLen)
			multiChunkPos = 0
		}
		table := &multiChunk[multiChunkPos]
		multiChunkPos++
		return table
	}
	maxVisibleRows := 0
	for partIndex, loaded := range reader.reader.parts {
		for _, column := range runner.projected {
			partColumn, ok := loaded.Part.Columns[column]
			if !ok {
				return nil, fmt.Errorf("typedcolumn: query-ready operator part %d missing column %s", loaded.Part.Descriptor.PartID, column)
			}
			_, stringColumn := stringColumns[column]
			if stringColumn && (partColumn.Definition.Type != ColumnTypeLowCardinalityCode || (partColumn.Definition.Encoding != EncodingLowCardinalityUint32 && partColumn.Definition.Encoding != EncodingNullableInt64)) {
				return nil, fmt.Errorf("typedcolumn: query-ready operator column %s type=%s encoding=%s want low-cardinality code", column, partColumn.Definition.Type, partColumn.Definition.Encoding)
			}
			if column == request.ValueColumn && (partColumn.Definition.Type != ColumnTypeInt64 || partColumn.Definition.Encoding == EncodingNullableInt64) {
				return nil, fmt.Errorf("typedcolumn: query-ready operator value column %s type=%s encoding=%s want non-null int64", column, partColumn.Definition.Type, partColumn.Definition.Encoding)
			}
		}
		visible := reader.reader.visibleRowsForPart(partIndex)
		visibleRows := len(visible.Rows)
		if visible.All {
			visibleRows = loaded.Part.Descriptor.RowCount
		}
		if visibleRows > maxVisibleRows {
			maxVisibleRows = visibleRows
		}
		var direct []QueryReadyExecutionColumnView
		if numProjected > 0 {
			lo := partIndex * numProjected
			hi := lo + numProjected
			direct = directSlab[lo:hi:hi]
			if partIndex < len(reader.executions) {
				for projected, column := range runner.projected {
					direct[projected], _ = reader.executions[partIndex].Column(column)
				}
			}
		}
		var directPredicates []queryReadyDirectPredicatePart
		if numPredicates > 0 {
			lo := partIndex * numPredicates
			hi := lo + numPredicates
			directPredicates = directPredSlab[lo:hi:hi]
			for predicateIndex := range runner.predicates {
				predicate := &runner.predicates[predicateIndex]
				column := direct[predicate.projected]
				directPredicate := queryReadyDirectPredicatePart{column: column, emptyAllowed: predicate.domain.emptyGlobal >= 0 && predicate.allowed[predicate.domain.emptyGlobal]}
				if column.kind == QueryReadyExecutionColumnCode && column.codeWidth == 1 && partIndex < len(predicate.domain.byPart) {
					translation := predicate.domain.byPart[partIndex]
					limit := len(translation)
					if limit > 256 {
						limit = 256
					}
					allowed := predicate.allowed
					allowedCount := 0
					var firstCode uint8
					var table *[256]bool
					for code := 0; code < limit; code++ {
						global := translation[code]
						if global >= 0 && global < len(allowed) && allowed[global] {
							allowedCount++
							if allowedCount == 1 {
								firstCode = uint8(code)
							} else {
								if table == nil {
									table = allocMultiAllowed8()
									table[firstCode] = true
								}
								table[code] = true
							}
						}
					}
					switch allowedCount {
					case 0:
						directPredicate.allowed8 = &emptyAllowed8Table
					case 1:
						directPredicate.allowed8 = &singleCodeAllowed8Tables[firstCode]
						if !directPredicate.emptyAllowed {
							directPredicate.singleCode = true
							directPredicate.targetCode = firstCode
						}
					default:
						directPredicate.allowed8 = table
					}
				}
				directPredicates[predicateIndex] = directPredicate
			}
		}
		runner.parts[partIndex] = queryReadyExecutionPart{
			part: loaded.Part, role: loaded.Ref.Role, visible: visible,
			direct: direct, predicates: directPredicates,
		}
	}
	runner.maxVisibleRows = maxVisibleRows
	groups := runner.groupDomain.len()
	switch request.Kind {
	case QueryReadyOperatorGroupCount:
		runner.counts = make([]int, groups)
	case QueryReadyOperatorGroupCountDistinct, QueryReadyOperatorGroupCountAndDistinct:
		distinct := runner.distinctDomain.len()
		bitWords, err := queryReadyGroupDistinctBitWords(groups, distinct)
		if err != nil {
			return nil, err
		}
		runner.counts = make([]int, groups)
		runner.distinctBitWords = bitWords
	case QueryReadyOperatorHourCount:
		runner.hourCounts = make([]int, 24)
	case QueryReadyOperatorGroupHourCount:
		runner.hourCounts = make([]int, groups*24)
	case QueryReadyOperatorGroupMinInt64, QueryReadyOperatorGroupMaxInt64, QueryReadyOperatorGroupSumInt64:
		if !runner.canRunDirectTopKMinMax() || !runner.canRunDirect() {
			runner.int64Values, runner.seenBits = make([]int64, groups), make([]uint64, (groups+63)/64)
		}
	case QueryReadyOperatorGroupInt64Span:
		runner.int64Values, runner.int64Max, runner.seenBits = make([]int64, groups), make([]int64, groups), make([]uint64, (groups+63)/64)
	case QueryReadyOperatorSumSecondOfDaySquare:
	}
	resultCapacity := groups
	if request.Kind == QueryReadyOperatorHourCount {
		resultCapacity = 24
	} else if request.Kind == QueryReadyOperatorGroupHourCount {
		resultCapacity *= 24
	}
	if request.Kind == QueryReadyOperatorSumSecondOfDaySquare {
		resultCapacity = 1
	}
	if runner.usesBoundedTopKShape() && request.TopK < resultCapacity {
		resultCapacity = request.TopK
	}
	if !(runner.canRunDirectTopKMinMax() && runner.canRunDirect()) && len(request.Predicates) == 3 && (request.Kind == QueryReadyOperatorGroupMinInt64 || request.Kind == QueryReadyOperatorGroupMaxInt64 || request.Kind == QueryReadyOperatorGroupInt64Span) {
		workers := min(runtime.GOMAXPROCS(0), len(runner.parts))
		if workers > 1 {
			seenWords := (groups + 63) / 64
			perWorkerBytes := int64(groups)*8 + int64(seenWords)*8
			if request.Kind == QueryReadyOperatorGroupInt64Span {
				perWorkerBytes = int64(groups)*16 + int64(seenWords)*8
			}
			if int64(workers-1)*perWorkerBytes <= queryReadyMaxFusedParallelWorkerBytes {
				runner.fusedWorkerLocal = true
				extra := (workers - 1) * groups
				extraSeen := (workers - 1) * seenWords
				runner.fusedWorkerValBuf = make([]int64, extra)
				runner.fusedWorkerSeenBuf = make([]uint64, extraSeen)
				if request.Kind == QueryReadyOperatorGroupInt64Span {
					runner.fusedWorkerMaxBuf = make([]int64, extra)
				}
			} else {
				runner.fusedSeen = make([]atomic.Bool, groups)
				if request.Kind != QueryReadyOperatorGroupMaxInt64 {
					runner.fusedMin = make([]atomic.Int64, groups)
				}
				if request.Kind == QueryReadyOperatorGroupMaxInt64 || request.Kind == QueryReadyOperatorGroupInt64Span {
					runner.fusedMax = make([]atomic.Int64, groups)
				}
			}
			runner.fusedWorkerErrors = make([]error, workers)
			runner.fusedWorkerRows = make([]int, workers)
			runner.fusedWorkerCodes = make([]int, workers)
		}
	}
	runner.resultGroups = make([]QueryReadyOperatorGroup, 0, resultCapacity)
	runner.prepareNanos = time.Since(started).Nanoseconds()
	return runner, nil
}

// PrepareOperator binds one operator to the immutable file-backed generation
// selected by Open. Query-independent structural, visibility, dictionary, and
// domain state is reused; payload values remain mapped direct vectors scanned
// by the operator on Run.
func (p *QueryReadyPreparedGeneration) PrepareOperator(request QueryReadyOperatorRequest) (*QueryReadyOperator, error) {
	started := time.Now()
	if p == nil || p.Closed() {
		return nil, errors.New("typedcolumn: query-ready prepared generation is closed")
	}
	if p.execution == nil {
		return nil, errors.New("typedcolumn: query-ready prepared generation has no execution state")
	}
	runner, err := PrepareQueryReadyOperator(p.execution, request)
	if err != nil {
		return nil, err
	}
	runner.prepareNanos = time.Since(started).Nanoseconds()
	return runner, nil
}

func prepareQueryReadyGenerationExecutionState(parts []QueryReadyPreparedPartView, tombstones []Tombstone) (*QueryReadyBaseDeltaReader, QueryReadyGenerationOpenStats, error) {
	refs := make([]PartRef, len(parts))
	partImages := make([]ColumnPartImage, len(parts))
	executions := make([]QueryReadyExecutionPartView, len(parts))
	readerStats := QueryReadyBaseDeltaStats{TotalParts: len(parts), TombstonesApplied: len(tombstones)}
	openStats := QueryReadyGenerationOpenStats{}
	denseDisjointScan := len(tombstones) == 0
	for _, preparedPart := range parts {
		if preparedPart.Role != PartRoleBase || preparedPart.View.Dependency.PrimaryIDMode != QueryReadyPrimaryIDDensePartLocal {
			denseDisjointScan = false
			break
		}
	}
	readOptions := ColumnPartImageReadOptions{}
	if !denseDisjointScan {
		readOptions.IncludeRowLocators = true
		readOptions.ValidateRowLocators = true
	}
	workers := min(runtime.GOMAXPROCS(0), len(parts))
	if workers <= 1 {
		for index, preparedPart := range parts {
			part, err := ColumnPartFromImageWithOptions(preparedPart.View.Image, readOptions)
			if err != nil {
				return nil, QueryReadyGenerationOpenStats{}, fmt.Errorf("typedcolumn: prepare query-ready operator part[%d]: %w", index, err)
			}
			refs[index] = PartRef{Role: preparedPart.Role, GenerationID: preparedPart.Generation, Part: part, PrimaryIDMode: preparedPart.View.Dependency.PrimaryIDMode, PrimaryIDBase: preparedPart.View.Dependency.PrimaryIDBase}
			partImages[index] = preparedPart.View.Image
			executions[index] = preparedPart.View.Execution
		}
	} else {
		var nextPart atomic.Int64
		workerErrs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(worker int) {
				defer wg.Done()
				for {
					index := int(nextPart.Add(1) - 1)
					if index >= len(parts) {
						return
					}
					preparedPart := parts[index]
					part, err := ColumnPartFromImageWithOptions(preparedPart.View.Image, readOptions)
					if err != nil {
						workerErrs[worker] = fmt.Errorf("typedcolumn: prepare query-ready operator part[%d]: %w", index, err)
						return
					}
					refs[index] = PartRef{Role: preparedPart.Role, GenerationID: preparedPart.Generation, Part: part, PrimaryIDMode: preparedPart.View.Dependency.PrimaryIDMode, PrimaryIDBase: preparedPart.View.Dependency.PrimaryIDBase}
					partImages[index] = preparedPart.View.Image
					executions[index] = preparedPart.View.Execution
				}
			}(w)
		}
		wg.Wait()
		for _, err := range workerErrs {
			if err != nil {
				return nil, QueryReadyGenerationOpenStats{}, err
			}
		}
	}
	for _, preparedPart := range parts {
		readerStats.PartsDecoded++
		readerStats.RowsMerged += preparedPart.View.Dependency.Rows
		readerStats.BytesDecoded += int64(preparedPart.View.Dependency.ImageBytes)
		openStats.PartsDecoded++
		if preparedPart.Role == PartRoleBase {
			readerStats.BaseInternalParts++
		} else {
			readerStats.DeltaParts++
		}
	}
	var partSet *PartSetReader
	var err error
	if denseDisjointScan {
		partSet, err = newDenseDisjointScanPartSetReader(refs)
	} else {
		partSet, err = NewPartSetReader(refs, tombstones)
	}
	if err != nil {
		return nil, QueryReadyGenerationOpenStats{}, err
	}
	reader := &QueryReadyBaseDeltaReader{reader: partSet, partImages: partImages, executions: executions, domains: make(map[string]queryReadyExecutionDomain), stats: readerStats}
	return reader, openStats, nil
}

func validateQueryReadyOperatorRequest(request QueryReadyOperatorRequest) error {
	if request.TopK < 0 {
		return errors.New("typedcolumn: query-ready operator top-K cannot be negative")
	}
	for i, predicate := range request.Predicates {
		if predicate.Column == "" || len(predicate.Values) == 0 {
			return fmt.Errorf("typedcolumn: query-ready predicate[%d] requires column and values", i)
		}
	}
	switch request.Kind {
	case QueryReadyOperatorGroupCount:
		if request.GroupColumn == "" {
			return errors.New("typedcolumn: query-ready group count requires group column")
		}
	case QueryReadyOperatorGroupCountDistinct, QueryReadyOperatorGroupCountAndDistinct:
		if request.GroupColumn == "" || request.DistinctColumn == "" {
			return errors.New("typedcolumn: query-ready count-distinct requires group and distinct columns")
		}
	case QueryReadyOperatorHourCount:
		if request.ValueColumn == "" {
			return errors.New("typedcolumn: query-ready hour count requires value column")
		}
	case QueryReadyOperatorGroupHourCount, QueryReadyOperatorGroupMinInt64, QueryReadyOperatorGroupMaxInt64, QueryReadyOperatorGroupSumInt64, QueryReadyOperatorGroupInt64Span:
		if request.GroupColumn == "" || request.ValueColumn == "" {
			return errors.New("typedcolumn: query-ready grouped int64 operator requires group and value columns")
		}
	case QueryReadyOperatorSumSecondOfDaySquare:
		if request.ValueColumn == "" {
			return errors.New("typedcolumn: query-ready expression requires value column")
		}
	default:
		return fmt.Errorf("typedcolumn: unsupported query-ready operator %q", request.Kind)
	}
	if request.TopK > 0 && request.Order != QueryReadyOrderInt64Asc && request.Order != QueryReadyOrderInt64Desc {
		return errors.New("typedcolumn: query-ready top-K requires int64 order")
	}
	return nil
}

func buildQueryReadyExecutionDomain(reader *QueryReadyBaseDeltaReader, column string) (queryReadyExecutionDomain, error) {
	if reader == nil {
		return queryReadyExecutionDomain{}, errors.New("typedcolumn: nil query-ready reader")
	}
	reader.domainMu.Lock()
	if reader.domains != nil {
		if domain, ok := reader.domains[column]; ok {
			reader.domainMu.Unlock()
			return domain, nil
		}
	}
	reader.domainMu.Unlock()

	var domain queryReadyExecutionDomain
	var err error
	usedPersisted := false
	if view, ok := reader.baseGlobalDicts[column]; ok && reader.basePartCount <= len(reader.partImages) && view.numParts == reader.basePartCount {
		var deltaImages []ColumnPartImage
		deltaHasNullable := false
		if len(reader.partImages) > reader.basePartCount {
			deltaImages = reader.partImages[reader.basePartCount:]
			for idx := reader.basePartCount; idx < len(reader.partImages); idx++ {
				if pc, ok := reader.reader.parts[idx].Part.Columns[column]; ok && pc.Definition.Encoding == EncodingNullableInt64 {
					deltaHasNullable = true
				}
			}
		}
		domain, err = materializePersistedQueryReadyDomain(view, len(reader.partImages), deltaImages, deltaHasNullable)
		usedPersisted = err == nil
	} else if len(reader.partImages) > 0 {
		domain, err = buildQueryReadyExecutionDomainFromPartImages(reader, column)
	} else {
		domain, err = buildQueryReadyExecutionDomainFromMaps(reader, column)
	}
	if err != nil {
		return queryReadyExecutionDomain{}, err
	}
	reader.domainMu.Lock()
	if reader.domains == nil {
		reader.domains = make(map[string]queryReadyExecutionDomain)
	}
	if _, exists := reader.domains[column]; !exists {
		reader.domains[column] = domain
		reader.stats.GlobalDictionaryConstructions++
		if usedPersisted {
			reader.stats.PersistedGlobalDictionaryLoads++
		}
	}
	reader.domainMu.Unlock()
	return domain, nil
}

func buildQueryReadyExecutionDomainFromPartImages(reader *QueryReadyBaseDeltaReader, column string) (queryReadyExecutionDomain, error) {
	numParts := len(reader.partImages)
	perPart := make([][]dictCodeValue, numParts)
	hasNullable := false
	for partIndex := 0; partIndex < numParts; partIndex++ {
		partColumn, ok := reader.reader.parts[partIndex].Part.Columns[column]
		if !ok {
			return queryReadyExecutionDomain{}, fmt.Errorf("typedcolumn: query-ready part %d missing column %s", partIndex, column)
		}
		if partColumn.Definition.Encoding == EncodingNullableInt64 {
			hasNullable = true
		}
	}
	workers := min(runtime.GOMAXPROCS(0), numParts)
	if workers <= 1 {
		var scratch []byte
		for partIndex := 0; partIndex < numParts; partIndex++ {
			var entries []dictCodeValue
			var found bool
			var err error
			entries, scratch, found, err = reader.partImages[partIndex].DictionaryEntriesForColumnInto(column, scratch)
			if err != nil {
				return queryReadyExecutionDomain{}, fmt.Errorf("typedcolumn: query-ready part %d decode dictionary %s: %w", partIndex, column, err)
			}
			if !found {
				def := reader.reader.parts[partIndex].Part.Columns[column].Definition
				if def.Type != ColumnTypeLowCardinalityCode || def.Encoding != EncodingNullableInt64 || def.Cardinality != 0 {
					return queryReadyExecutionDomain{}, fmt.Errorf("typedcolumn: query-ready part %d missing dictionary for %s", partIndex, column)
				}
			}
			perPart[partIndex] = entries
		}
	} else {
		var nextPart atomic.Int64
		workerErrs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(worker int) {
				defer wg.Done()
				var scratch []byte
				for {
					partIndex := int(nextPart.Add(1) - 1)
					if partIndex >= numParts {
						return
					}
					var entries []dictCodeValue
					var found bool
					var err error
					entries, scratch, found, err = reader.partImages[partIndex].DictionaryEntriesForColumnInto(column, scratch)
					if err != nil {
						workerErrs[worker] = fmt.Errorf("typedcolumn: query-ready part %d decode dictionary %s: %w", partIndex, column, err)
						return
					}
					if !found {
						def := reader.reader.parts[partIndex].Part.Columns[column].Definition
						if def.Type != ColumnTypeLowCardinalityCode || def.Encoding != EncodingNullableInt64 || def.Cardinality != 0 {
							workerErrs[worker] = fmt.Errorf("typedcolumn: query-ready part %d missing dictionary for %s", partIndex, column)
							return
						}
					}
					perPart[partIndex] = entries
				}
			}(w)
		}
		wg.Wait()
		for _, err := range workerErrs {
			if err != nil {
				return queryReadyExecutionDomain{}, err
			}
		}
	}

	totalEntries := 0
	for _, entries := range perPart {
		totalEntries += len(entries)
	}
	const numShards = 8
	if totalEntries >= 16384 && workers >= 2 {
		shardHash := func(s string) int {
			var h uint64 = 14695981039346656037
			n := len(s)
			if n <= 16 {
				for i := 0; i < n; i++ {
					h ^= uint64(s[i])
					h *= 1099511628211
				}
			} else {
				for i := n - 12; i < n; i++ {
					h ^= uint64(s[i])
					h *= 1099511628211
				}
				h ^= uint64(s[0]) ^ (uint64(n) << 8)
				h *= 1099511628211
			}
			return int((h ^ (h >> 33)) & (numShards - 1))
		}
		shardMaps := make([]map[string]int, numShards)
		shardVals := make([][]string, numShards)
		var wg sync.WaitGroup
		wg.Add(numShards)
		for s := 0; s < numShards; s++ {
			go func(shard int) {
				defer wg.Done()
				m := make(map[string]int, totalEntries/(numShards*4)+16)
				vals := make([]string, 0, totalEntries/(numShards*4)+16)
				if shard == shardHash("") && hasNullable {
					m[""] = 0
					vals = append(vals, "")
				}
				for _, entries := range perPart {
					for _, e := range entries {
						if shardHash(e.value) != shard {
							continue
						}
						if _, ok := m[e.value]; !ok {
							m[e.value] = len(vals)
							vals = append(vals, e.value)
						}
					}
				}
				shardMaps[shard] = m
				shardVals[shard] = vals
			}(s)
		}
		wg.Wait()
		shardBases := [numShards]int{}
		totalUnique := 0
		for s := 0; s < numShards; s++ {
			shardBases[s] = totalUnique
			totalUnique += len(shardVals[s])
		}
		domain := queryReadyExecutionDomain{
			values:      make([]string, totalUnique),
			byPart:      make([][]int, numParts),
			emptyGlobal: -1,
		}
		for s := 0; s < numShards; s++ {
			copy(domain.values[shardBases[s]:], shardVals[s])
		}
		emptyShard := shardHash("")
		if localEmpty, ok := shardMaps[emptyShard][""]; ok {
			domain.emptyGlobal = shardBases[emptyShard] + localEmpty
		}
		var nextPart atomic.Int64
		workerErrs := make([]error, workers)
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(worker int) {
				defer wg.Done()
				for {
					partIndex := int(nextPart.Add(1) - 1)
					if partIndex >= numParts {
						return
					}
					entries := perPart[partIndex]
					maxCode := int64(-1)
					for _, e := range entries {
						if e.code > maxCode {
							maxCode = e.code
						}
					}
					translation := make([]int, int(maxCode)+1)
					for i := range translation {
						translation[i] = -1
					}
					for _, e := range entries {
						if e.code < 0 || int(e.code) >= len(translation) {
							workerErrs[worker] = errors.New("typedcolumn: invalid query-ready dictionary translation")
							return
						}
						sh := shardHash(e.value)
						localIdx, ok := shardMaps[sh][e.value]
						if !ok {
							workerErrs[worker] = errors.New("typedcolumn: invalid query-ready dictionary translation")
							return
						}
						translation[e.code] = shardBases[sh] + localIdx
					}
					domain.byPart[partIndex] = translation
				}
			}(w)
		}
		wg.Wait()
		for _, err := range workerErrs {
			if err != nil {
				return queryReadyExecutionDomain{}, err
			}
		}
		return domain, nil
	}

	initialCap := 16
	if numParts > 0 && len(perPart[0]) > initialCap {
		initialCap = len(perPart[0]) * 4
	}
	valueToGlobal := make(map[string]int, initialCap)
	domain := queryReadyExecutionDomain{
		values:      make([]string, 0, initialCap),
		byPart:      make([][]int, numParts),
		emptyGlobal: -1,
	}
	if hasNullable {
		valueToGlobal[""] = 0
		domain.values = append(domain.values, "")
		domain.emptyGlobal = 0
	}
	for partIndex, entries := range perPart {
		maxCode := int64(-1)
		for _, e := range entries {
			if e.code > maxCode {
				maxCode = e.code
			}
		}
		translation := make([]int, int(maxCode)+1)
		for i := range translation {
			translation[i] = -1
		}
		for _, e := range entries {
			if e.code < 0 || int(e.code) >= len(translation) {
				return queryReadyExecutionDomain{}, errors.New("typedcolumn: invalid query-ready dictionary translation")
			}
			global, ok := valueToGlobal[e.value]
			if !ok {
				global = len(domain.values)
				valueToGlobal[e.value] = global
				domain.values = append(domain.values, e.value)
				if e.value == "" {
					domain.emptyGlobal = global
				}
			}
			translation[e.code] = global
		}
		domain.byPart[partIndex] = translation
	}
	return domain, nil
}

func buildQueryReadyExecutionDomainFromMaps(reader *QueryReadyBaseDeltaReader, column string) (queryReadyExecutionDomain, error) {
	valueToGlobal := make(map[string]int)
	for partIndex, dictionaries := range reader.dictionaries {
		partColumn, ok := reader.reader.parts[partIndex].Part.Columns[column]
		if !ok {
			return queryReadyExecutionDomain{}, fmt.Errorf("typedcolumn: query-ready part %d missing column %s", partIndex, column)
		}
		if partColumn.Definition.Encoding == EncodingNullableInt64 {
			valueToGlobal[""] = 0
		}
		values, ok := dictionaries[column]
		if !ok {
			definition := partColumn.Definition
			if definition.Type != ColumnTypeLowCardinalityCode || definition.Encoding != EncodingNullableInt64 || definition.Cardinality != 0 {
				return queryReadyExecutionDomain{}, fmt.Errorf("typedcolumn: query-ready part %d missing dictionary for %s", partIndex, column)
			}
			values = map[int64]string{}
		}
		for _, value := range values {
			valueToGlobal[value] = 0
		}
	}
	domain := queryReadyExecutionDomain{values: make([]string, 0, len(valueToGlobal)), byPart: make([][]int, len(reader.dictionaries)), emptyGlobal: -1}
	for value := range valueToGlobal {
		domain.values = append(domain.values, value)
	}
	sort.Strings(domain.values)
	for idx, value := range domain.values {
		valueToGlobal[value] = idx
	}
	if emptyIdx, ok := valueToGlobal[""]; ok {
		domain.emptyGlobal = emptyIdx
	}
	for partIndex, dictionaries := range reader.dictionaries {
		local := dictionaries[column]
		maxCode := int64(-1)
		for code := range local {
			if code > maxCode {
				maxCode = code
			}
		}
		translation := make([]int, int(maxCode)+1)
		for i := range translation {
			translation[i] = -1
		}
		for code, value := range local {
			global, ok := valueToGlobal[value]
			if !ok || code < 0 || int(code) >= len(translation) {
				return queryReadyExecutionDomain{}, errors.New("typedcolumn: invalid query-ready dictionary translation")
			}
			translation[code] = global
		}
		domain.byPart[partIndex] = translation
	}
	return domain, nil
}

func scanQueryReadyColumn(scanner *ColumnPartScanner, name string, valuesDst []int64, nullsDst, defaultsDst []bool, visible partSetVisibleRows) ([]int64, []bool, []bool, PartScanDiagnostics, error) {
	column, ok := scanner.part.Columns[name]
	if !ok {
		return nil, nil, nil, PartScanDiagnostics{}, fmt.Errorf("typedcolumn: missing column %s", name)
	}
	if column.Definition.Encoding != EncodingNullableInt64 {
		var values []int64
		var diagnostics PartScanDiagnostics
		var err error
		if visible.All {
			values, diagnostics, err = scanner.scanColumnInto(name, valuesDst)
		} else {
			values, diagnostics, err = scanner.scanColumnRowsInto(name, valuesDst, visible.Rows)
		}
		return values, nullsDst[:0], defaultsDst[:0], diagnostics, err
	}
	rows := visible.Rows
	outputRows := len(rows)
	if visible.All {
		outputRows = scanner.part.Descriptor.RowCount
	}
	values := ensureInt64Len(valuesDst[:0], outputRows)
	nulls := ensureBoolLen(nullsDst[:0], outputRows)
	defaults := ensureBoolLen(defaultsDst[:0], outputRows)
	if outputRows == 0 {
		return values, nulls, defaults, PartScanDiagnostics{}, nil
	}
	if !visible.All && (rows[0] < 0 || rows[len(rows)-1] >= scanner.part.Descriptor.RowCount) {
		return nil, nil, nil, PartScanDiagnostics{}, fmt.Errorf("typedcolumn: visible row range [%d,%d] outside part rows=%d", rows[0], rows[len(rows)-1], scanner.part.Descriptor.RowCount)
	}
	var diagnostics PartScanDiagnostics
	selected := 0
	coveredStart, coveredEnd := -1, -1
	for _, block := range column.Blocks {
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		start := selected
		if !visible.All {
			for selected < len(rows) && rows[selected] < first {
				return nil, nil, nil, diagnostics, fmt.Errorf("typedcolumn: visible row %d before block first row %d", rows[selected], first)
			}
			start = selected
			for selected < len(rows) && rows[selected] < limit {
				selected++
			}
			if start == selected {
				continue
			}
		}
		decodedValues, decodedNulls, decodedDefaults, err := scanner.reader.DecodeNullableInt64Into(scanner.values[:0], scanner.nulls[:0], scanner.defaults[:0], block.Granule)
		if err != nil {
			return nil, nil, nil, diagnostics, err
		}
		scanner.values, scanner.nulls, scanner.defaults = decodedValues, decodedNulls, decodedDefaults
		if len(decodedValues) != block.Descriptor.RowCount || len(decodedNulls) != block.Descriptor.RowCount || len(decodedDefaults) != block.Descriptor.RowCount {
			return nil, nil, nil, diagnostics, fmt.Errorf("typedcolumn: nullable block rows=%d decoded values/nulls/defaults=%d/%d/%d", block.Descriptor.RowCount, len(decodedValues), len(decodedNulls), len(decodedDefaults))
		}
		if err := validateNullableDecodedCarrierValues(column.Definition.Type, decodedValues); err != nil {
			return nil, nil, nil, diagnostics, err
		}
		if visible.All {
			copy(values[first:limit], decodedValues)
			copy(nulls[first:limit], decodedNulls)
			copy(defaults[first:limit], decodedDefaults)
		} else {
			for output, partRow := range rows[start:selected] {
				decodedRow := partRow - first
				destination := start + output
				values[destination], nulls[destination], defaults[destination] = decodedValues[decodedRow], decodedNulls[decodedRow], decodedDefaults[decodedRow]
			}
		}
		diagnostics.BlocksDecoded++
		diagnostics.BytesDecoded += block.Granule.RawBytes
		coveredStart, coveredEnd = extendGranuleCoverage(coveredStart, coveredEnd, block.Descriptor.FirstGranule, block.Descriptor.LastGranule, &diagnostics.GranulesDecoded)
	}
	if !visible.All && selected != len(rows) {
		return nil, nil, nil, diagnostics, fmt.Errorf("typedcolumn: %d visible rows outside column %s blocks", len(rows)-selected, name)
	}
	if coveredStart >= 0 {
		diagnostics.GranulesDecoded += coveredEnd - coveredStart + 1
	}
	diagnostics.RowsScanned = outputRows
	return values, nulls, defaults, diagnostics, nil
}

func (r *QueryReadyOperator) Run() (QueryReadyOperatorResult, error) {
	if r == nil || r.reader == nil {
		return QueryReadyOperatorResult{}, errors.New("typedcolumn: nil query-ready operator")
	}
	stats := QueryReadyExecutionStats{EncodedBaseDeltaExecutions: 1, PreparedParts: len(r.parts), Predicates: len(r.predicates), DictionaryDomains: len(r.domains), PreparationNanos: r.prepareNanos}
	visibility := r.reader.reader.VisibilityStats()
	stats.RowsCandidate, stats.RowsVisible = visibility.InputRows, visibility.VisibleRows
	stats.RowsSuperseded, stats.RowsDeleted = visibility.SupersededRows, visibility.DeletedRows
	for _, part := range r.parts {
		if part.role == PartRoleBase {
			stats.BaseParts++
		} else {
			stats.DeltaParts++
		}
	}
	clear(r.counts)
	clear(r.distinctBits)
	r.useDistinctCounts = false
	clear(r.hourCounts)
	clear(r.seenBits)
	r.resultGroups = r.resultGroups[:0]
	if r.canRunDirect() {
		return r.runDirect(stats)
	}
	r.ensureDistinctBits()
	var expressionSum int64
	for partIndex := range r.parts {
		part := &r.parts[partIndex]
		phaseStart := time.Now()
		if part.scanner == nil {
			part.scanner = part.part.NewScanner()
		}
		if len(part.values) != len(r.projected) {
			part.values = make([][]int64, len(r.projected))
			part.nulls = make([][]bool, len(r.projected))
			part.defaults = make([][]bool, len(r.projected))
		}
		scanner := part.scanner
		for projected, column := range r.projected {
			values, nulls, defaults, diag, err := scanQueryReadyColumn(scanner, column, part.values[projected], part.nulls[projected], part.defaults[projected], part.visible)
			if err != nil {
				return QueryReadyOperatorResult{Stats: stats}, err
			}
			part.values[projected] = values
			part.nulls[projected], part.defaults[projected] = nulls, defaults
			stats.DecodedBlocks += diag.BlocksDecoded
			stats.DecodedBytes += int64(diag.BytesDecoded)
		}
		rows := len(part.visible.Rows)
		if part.visible.All {
			rows = part.part.Descriptor.RowCount
		}
		part.decodedRows = rows
		stats.RowsScanned += rows
		if part.role == PartRoleBase {
			stats.BaseRowsScanned += rows
			stats.BaseScanNanos += time.Since(phaseStart).Nanoseconds()
		} else {
			stats.DeltaRowsScanned += rows
			stats.DeltaMergeNanos += time.Since(phaseStart).Nanoseconds()
		}
		fusedStarted := time.Now()
		if matched, handled, err := r.reduceFusedDecodedGroupedInt64(partIndex, part, rows, &stats); handled {
			fusedElapsed := time.Since(fusedStarted).Nanoseconds()
			stats.FusedPredicateReductionExecutions = 1
			stats.FusedPredicateReductionWorkers = 1
			stats.FusedPredicateReductionNanos += fusedElapsed
			if part.role == PartRoleBase {
				stats.BaseScanNanos += fusedElapsed
			} else {
				stats.DeltaMergeNanos += fusedElapsed
			}
			stats.RowsMatched += matched
			if err != nil {
				return QueryReadyOperatorResult{Stats: stats}, err
			}
			continue
		}
		if cap(r.matchedRows) < rows {
			capHint := r.maxVisibleRows
			if capHint < rows {
				capHint = rows
			}
			r.matchedRows = make([]int, 0, capHint)
		} else {
			r.matchedRows = r.matchedRows[:0]
		}
		predicateStart := time.Now()
		for row := 0; row < rows; row++ {
			matched, err := r.rowMatches(partIndex, part, row, &stats)
			if err != nil {
				stats.PredicateNanos += time.Since(predicateStart).Nanoseconds()
				return QueryReadyOperatorResult{Stats: stats}, err
			}
			if matched {
				r.matchedRows = append(r.matchedRows, row)
			}
		}
		stats.PredicateNanos += time.Since(predicateStart).Nanoseconds()
		stats.RowsMatched += len(r.matchedRows)
		reductionStart := time.Now()
		for _, row := range r.matchedRows {
			if err := r.reduceRow(partIndex, part, row, &expressionSum, &stats); err != nil {
				stats.ReductionNanos += time.Since(reductionStart).Nanoseconds()
				return QueryReadyOperatorResult{Stats: stats}, err
			}
		}
		stats.ReductionNanos += time.Since(reductionStart).Nanoseconds()
	}
	shapeStart := time.Now()
	if err := r.shapeGroups(expressionSum, &stats); err != nil {
		stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
		return QueryReadyOperatorResult{Stats: stats}, err
	}
	stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
	orderStart := time.Now()
	r.orderAndLimit()
	stats.OrderingTopKNanos = time.Since(orderStart).Nanoseconds()
	stats.GroupsReturned = len(r.resultGroups)
	stats.ScratchBytes = r.scratchBytes()
	return QueryReadyOperatorResult{Groups: r.resultGroups, Stats: stats}, nil
}

func (r *QueryReadyOperator) reduceFusedDecodedGroupedInt64(partIndex int, part *queryReadyExecutionPart, rows int, stats *QueryReadyExecutionStats) (int, bool, error) {
	switch r.request.Kind {
	case QueryReadyOperatorGroupMinInt64, QueryReadyOperatorGroupMaxInt64, QueryReadyOperatorGroupSumInt64, QueryReadyOperatorGroupInt64Span:
	default:
		return 0, false, nil
	}
	if len(r.predicates) == 0 {
		return 0, false, nil
	}
	matchedRows := 0
	var unusedExpressionSum int64
	for row := 0; row < rows; row++ {
		matched, err := r.rowMatches(partIndex, part, row, stats)
		if err != nil {
			return matchedRows, true, err
		}
		if !matched {
			continue
		}
		if err := r.reduceRow(partIndex, part, row, &unusedExpressionSum, stats); err != nil {
			return matchedRows, true, err
		}
		matchedRows++
	}
	return matchedRows, true, nil
}

func (r *QueryReadyOperator) canRunDirect() bool {
	if r == nil || len(r.parts) == 0 {
		return false
	}
	for i := range r.parts {
		part := &r.parts[i]
		if !part.visible.All || len(part.direct) != len(r.projected) {
			return false
		}
		for projected := range r.projected {
			column := part.direct[projected]
			if column.rows != part.part.Descriptor.RowCount || (column.kind != QueryReadyExecutionColumnCode && column.kind != QueryReadyExecutionColumnInt64) {
				return false
			}
		}
	}
	return true
}

func (r *QueryReadyOperator) runDirect(stats QueryReadyExecutionStats) (QueryReadyOperatorResult, error) {
	if result, handled := r.runDirectTopKMinMax(stats); handled {
		return result.result, result.err
	}
	if result, handled := r.runDirectFusedParallel(stats); handled {
		return result.result, result.err
	}
	if result, handled := r.runDirectAnalyticParallel(stats); handled {
		return result.result, result.err
	}
	r.ensureDistinctBits()
	var expressionSum int64
	for partIndex := range r.parts {
		part := &r.parts[partIndex]
		rows := part.part.Descriptor.RowCount
		stats.RowsScanned += rows
		if part.role == PartRoleBase {
			stats.BaseRowsScanned += rows
		} else {
			stats.DeltaRowsScanned += rows
		}
		for _, column := range part.direct {
			stats.DecodedBytes += int64(len(column.values) + len(column.absent))
		}
		var selected []int
		predicateStarted := time.Now()
		if len(r.predicates) != 0 {
			if err := r.selectDirectRows(partIndex, part, rows); err != nil {
				stats.PredicateNanos += time.Since(predicateStarted).Nanoseconds()
				return QueryReadyOperatorResult{Stats: stats}, err
			}
			selected = r.matchedRows
			stats.RowsMatched += len(selected)
		} else {
			stats.RowsMatched += rows
		}
		stats.PredicateNanos += time.Since(predicateStarted).Nanoseconds()
		reductionStarted := time.Now()
		if err := r.reduceDirectPart(partIndex, part, rows, selected, &expressionSum, &stats); err != nil {
			stats.ReductionNanos += time.Since(reductionStarted).Nanoseconds()
			return QueryReadyOperatorResult{Stats: stats}, err
		}
		elapsed := time.Since(reductionStarted).Nanoseconds()
		stats.ReductionNanos += elapsed
		if part.role == PartRoleBase {
			stats.BaseScanNanos += elapsed
		} else {
			stats.DeltaMergeNanos += elapsed
		}
	}
	shapeStart := time.Now()
	if err := r.shapeGroups(expressionSum, &stats); err != nil {
		stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
		return QueryReadyOperatorResult{Stats: stats}, err
	}
	stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
	orderStart := time.Now()
	r.orderAndLimit()
	stats.OrderingTopKNanos = time.Since(orderStart).Nanoseconds()
	stats.GroupsReturned = len(r.resultGroups)
	stats.ScratchBytes = r.scratchBytes()
	return QueryReadyOperatorResult{Groups: r.resultGroups, Stats: stats}, nil
}

type queryReadyFusedParallelResult struct {
	result QueryReadyOperatorResult
	err    error
}

func (r *QueryReadyOperator) runDirectFusedParallel(stats QueryReadyExecutionStats) (queryReadyFusedParallelResult, bool) {
	switch r.request.Kind {
	case QueryReadyOperatorGroupMinInt64, QueryReadyOperatorGroupMaxInt64, QueryReadyOperatorGroupInt64Span:
	default:
		return queryReadyFusedParallelResult{}, false
	}
	workers := len(r.fusedWorkerRows)
	groups := r.groupDomain.len()
	if workers < 2 {
		return queryReadyFusedParallelResult{}, false
	}
	seenWords := (groups + 63) / 64
	if r.fusedWorkerLocal {
		extra := (workers - 1) * groups
		extraSeen := (workers - 1) * seenWords
		if len(r.fusedWorkerValBuf) != extra || len(r.fusedWorkerSeenBuf) != extraSeen {
			return queryReadyFusedParallelResult{}, false
		}
		if r.request.Kind == QueryReadyOperatorGroupInt64Span && len(r.fusedWorkerMaxBuf) != extra {
			return queryReadyFusedParallelResult{}, false
		}
	} else {
		if len(r.fusedSeen) != groups {
			return queryReadyFusedParallelResult{}, false
		}
		if r.request.Kind != QueryReadyOperatorGroupMaxInt64 && len(r.fusedMin) != groups {
			return queryReadyFusedParallelResult{}, false
		}
		if (r.request.Kind == QueryReadyOperatorGroupMaxInt64 || r.request.Kind == QueryReadyOperatorGroupInt64Span) && len(r.fusedMax) != groups {
			return queryReadyFusedParallelResult{}, false
		}
	}
	for partIndex := range r.parts {
		part := &r.parts[partIndex]
		rows := part.part.Descriptor.RowCount
		if len(part.predicates) != 3 || len(r.predicates) != 3 || partIndex >= len(r.groupDomain.byPart) {
			return queryReadyFusedParallelResult{}, false
		}
		for predicateIndex := range part.predicates {
			predicate := &part.predicates[predicateIndex]
			if predicate.allowed8 == nil || len(predicate.column.values) < rows {
				return queryReadyFusedParallelResult{}, false
			}
		}
		groupColumn := part.direct[r.groupProjected]
		valueColumn := part.direct[r.valueProjected]
		if groupColumn.kind != QueryReadyExecutionColumnCode || valueColumn.kind != QueryReadyExecutionColumnInt64 ||
			groupColumn.rows < rows || valueColumn.rows < rows ||
			len(groupColumn.values) < rows*groupColumn.codeWidth || len(valueColumn.values) < rows*8 {
			return queryReadyFusedParallelResult{}, false
		}
	}

	if !r.fusedWorkerLocal {
		r.resetFusedAtomic(r.request.Kind, workers, groups)
	}
	clear(r.fusedWorkerErrors)
	clear(r.fusedWorkerRows)
	clear(r.fusedWorkerCodes)
	started := time.Now()
	var wait sync.WaitGroup
	wait.Add(workers - 1)
	kind := r.request.Kind
	emptyGlobal := r.groupDomain.emptyGlobal
	useLocal := r.fusedWorkerLocal
	runWorker := func(worker int) {
		if worker != 0 {
			defer wait.Done()
		}
		var localVals, localMax []int64
		var localSeen []uint64
		if useLocal {
			if worker == 0 {
				localVals, localMax, localSeen = r.int64Values, r.int64Max, r.seenBits
			} else {
				off := (worker - 1) * groups
				seenOff := (worker - 1) * seenWords
				localVals = r.fusedWorkerValBuf[off : off+groups]
				localSeen = r.fusedWorkerSeenBuf[seenOff : seenOff+seenWords]
				clear(localSeen)
				if kind == QueryReadyOperatorGroupInt64Span {
					localMax = r.fusedWorkerMaxBuf[off : off+groups]
				}
			}
		}
		var matchBuf [queryReadyDirectMatchBatchSize]int
		matched, translated := 0, 0
		for partIndex := worker; partIndex < len(r.parts); partIndex += workers {
			part := &r.parts[partIndex]
			rows := part.part.Descriptor.RowCount
			p0, p1, p2 := &part.predicates[0], &part.predicates[1], &part.predicates[2]
			groupColumn := part.direct[r.groupProjected]
			valueColumn := part.direct[r.valueProjected]
			groupTranslation := r.groupDomain.byPart[partIndex]
			for cursor := 0; cursor < rows; {
				var n int
				cursor, n = nextMatchedDirectBatch3(cursor, rows, p0, p1, p2, matchBuf[:])
				if n == 0 {
					break
				}
				var tr int
				var err error
				if useLocal {
					tr, err = reduceFusedBatchLocal(kind, matchBuf[:n], rows, groupColumn, valueColumn, groupTranslation, emptyGlobal, localVals, localMax, localSeen)
				} else {
					tr, err = r.reduceFusedBatchAtomic(kind, matchBuf[:n], rows, groupColumn, valueColumn, groupTranslation, emptyGlobal)
				}
				if err != nil {
					r.fusedWorkerErrors[worker] = err
					return
				}
				matched += n
				translated += tr
			}
		}
		r.fusedWorkerRows[worker], r.fusedWorkerCodes[worker] = matched, translated
	}
	for worker := 1; worker < workers; worker++ {
		go runWorker(worker)
	}
	runWorker(0)
	wait.Wait()
	elapsed := time.Since(started).Nanoseconds()
	for worker := range r.fusedWorkerErrors {
		if err := r.fusedWorkerErrors[worker]; err != nil {
			stats.FusedPredicateReductionExecutions = 1
			stats.FusedPredicateReductionWorkers = workers
			stats.FusedPredicateReductionNanos = elapsed
			return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: err}, true
		}
		stats.RowsMatched += r.fusedWorkerRows[worker]
		stats.CodeTranslations += r.fusedWorkerCodes[worker]
	}
	for partIndex := range r.parts {
		part := &r.parts[partIndex]
		rows := part.part.Descriptor.RowCount
		stats.RowsScanned += rows
		if part.role == PartRoleBase {
			stats.BaseRowsScanned += rows
		} else {
			stats.DeltaRowsScanned += rows
		}
		for _, column := range part.direct {
			stats.DecodedBytes += int64(len(column.values) + len(column.absent))
		}
	}
	if useLocal {
		r.mergeFusedWorkerLocal(kind, workers, groups, seenWords)
	} else {
		r.finalizeFusedAtomic(kind, workers, groups, seenWords)
	}
	stats.FusedPredicateReductionExecutions = 1
	stats.FusedPredicateReductionWorkers = workers
	stats.FusedPredicateReductionNanos = elapsed
	if stats.DeltaRowsScanned == 0 {
		stats.BaseScanNanos = elapsed
	} else if stats.BaseRowsScanned == 0 {
		stats.DeltaMergeNanos = elapsed
	} else {
		// The fused worker pool scans base and append-only delta parts in one
		// interval. Attribute that indivisible interval to the public scan
		// total instead of dropping it when both roles are present.
		stats.BaseScanNanos = elapsed
	}
	shapeStart := time.Now()
	if err := r.shapeGroups(0, &stats); err != nil {
		stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
		return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: err}, true
	}
	stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
	orderStart := time.Now()
	r.orderAndLimit()
	stats.OrderingTopKNanos = time.Since(orderStart).Nanoseconds()
	stats.GroupsReturned = len(r.resultGroups)
	stats.ScratchBytes = r.scratchBytes()
	return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Groups: r.resultGroups, Stats: stats}}, true
}

func nextMatchedDirectBatch1(start, rows int, p0 *queryReadyDirectPredicatePart, dst []int) (int, int) {
	n := 0
	limit := len(dst)
	if !p0.emptyAllowed {
		v0 := p0.column.values[:rows]
		a0 := p0.allowed8
		abs0 := p0.column.absent
		if len(abs0) == 0 {
			if p0.singleCode {
				return colsimd.FilterEq1Uint8Indices(v0, p0.targetCode, start, rows, dst)
			}
			for row := start; row < rows; row++ {
				if a0[v0[row]] {
					dst[n] = row
					n++
					if n == limit {
						return row + 1, n
					}
				}
			}
			return rows, n
		}
		for row := start; row < rows; row++ {
			if !a0[v0[row]] || abs0[row>>3]&(uint8(1)<<uint(row&7)) != 0 {
				continue
			}
			dst[n] = row
			n++
			if n == limit {
				return row + 1, n
			}
		}
		return rows, n
	}
	for row := start; row < rows; row++ {
		if p0.matches8(row) {
			dst[n] = row
			n++
			if n == limit {
				return row + 1, n
			}
		}
	}
	return rows, n
}

func nextMatchedDirectBatch2(start, rows int, p0, p1 *queryReadyDirectPredicatePart, dst []int) (int, int) {
	n := 0
	limit := len(dst)
	if !p0.emptyAllowed && !p1.emptyAllowed {
		v0, v1 := p0.column.values[:rows], p1.column.values[:rows]
		a0, a1 := p0.allowed8, p1.allowed8
		abs0, abs1 := p0.column.absent, p1.column.absent
		if p0.singleCode && p1.singleCode {
			if len(abs0) == 0 && len(abs1) == 0 {
				return colsimd.FilterEq2Uint8Indices(v0, v1, p0.targetCode, p1.targetCode, start, rows, dst)
			}
			return colsimd.FilterEq2Uint8IndicesMasked(v0, v1, p0.targetCode, p1.targetCode, abs0, abs1, start, rows, dst)
		}
		if len(abs0) == 0 && len(abs1) == 0 {
			for row := start; row < rows; row++ {
				if a1[v1[row]] && a0[v0[row]] {
					dst[n] = row
					n++
					if n == limit {
						return row + 1, n
					}
				}
			}
			return rows, n
		}
		for row := start; row < rows; row++ {
			if !a0[v0[row]] || !a1[v1[row]] {
				continue
			}
			if (len(abs0) != 0 && abs0[row>>3]&(uint8(1)<<uint(row&7)) != 0) ||
				(len(abs1) != 0 && abs1[row>>3]&(uint8(1)<<uint(row&7)) != 0) {
				continue
			}
			dst[n] = row
			n++
			if n == limit {
				return row + 1, n
			}
		}
		return rows, n
	}
	for row := start; row < rows; row++ {
		if p0.matches8(row) && p1.matches8(row) {
			dst[n] = row
			n++
			if n == limit {
				return row + 1, n
			}
		}
	}
	return rows, n
}

func nextMatchedDirectBatch3(start, rows int, p0, p1, p2 *queryReadyDirectPredicatePart, dst []int) (int, int) {
	n := 0
	limit := len(dst)
	if !p0.emptyAllowed && !p1.emptyAllowed && !p2.emptyAllowed {
		v0, v1, v2 := p0.column.values[:rows], p1.column.values[:rows], p2.column.values[:rows]
		a0, a1, a2 := p0.allowed8, p1.allowed8, p2.allowed8
		abs0, abs1, abs2 := p0.column.absent, p1.column.absent, p2.column.absent
		if p0.singleCode && p1.singleCode && p2.singleCode {
			if len(abs0) == 0 && len(abs1) == 0 && len(abs2) == 0 {
				return colsimd.FilterEq3Uint8Indices(v0, v1, v2, p0.targetCode, p1.targetCode, p2.targetCode, start, rows, dst)
			}
			return colsimd.FilterEq3Uint8IndicesMasked(v0, v1, v2, p0.targetCode, p1.targetCode, p2.targetCode, abs0, abs1, abs2, start, rows, dst)
		}
		if len(abs0) == 0 && len(abs1) == 0 && len(abs2) == 0 {
			for row := start; row < rows; row++ {
				if a2[v2[row]] && a1[v1[row]] && a0[v0[row]] {
					dst[n] = row
					n++
					if n == limit {
						return row + 1, n
					}
				}
			}
			return rows, n
		}
		for row := start; row < rows; row++ {
			if !a0[v0[row]] || !a1[v1[row]] || !a2[v2[row]] {
				continue
			}
			if (len(abs0) != 0 && abs0[row>>3]&(uint8(1)<<uint(row&7)) != 0) ||
				(len(abs1) != 0 && abs1[row>>3]&(uint8(1)<<uint(row&7)) != 0) ||
				(len(abs2) != 0 && abs2[row>>3]&(uint8(1)<<uint(row&7)) != 0) {
				continue
			}
			dst[n] = row
			n++
			if n == limit {
				return row + 1, n
			}
		}
		return rows, n
	}
	for row := start; row < rows; row++ {
		if p0.matches8(row) && p1.matches8(row) && p2.matches8(row) {
			dst[n] = row
			n++
			if n == limit {
				return row + 1, n
			}
		}
	}
	return rows, n
}

func translateDirectBatchErr(errPrefix string, l0, l1, l2, l3 uint, translation []int) error {
	utLen := uint(len(translation))
	for _, local := range [4]uint{l0, l1, l2, l3} {
		if local >= utLen || translation[local] < 0 {
			return fmt.Errorf("%s code=%d outside domain", errPrefix, local)
		}
	}
	return fmt.Errorf("%s code outside domain", errPrefix)
}

func translateDirectBatch(batch []int, rows int, col QueryReadyExecutionColumnView, translation []int, emptyGlobal int, dst []int, errPrefix string) (int, error) {
	n := len(batch)
	if n == 0 {
		return 0, nil
	}
	_ = batch[n-1]
	_ = dst[n-1]
	utLen := uint(len(translation))
	if len(col.absent) == 0 {
		switch col.codeWidth {
		case 1:
			vals := col.values[:rows]
			i := 0
			for ; i+3 < n; i += 4 {
				l0 := uint(vals[batch[i]])
				l1 := uint(vals[batch[i+1]])
				l2 := uint(vals[batch[i+2]])
				l3 := uint(vals[batch[i+3]])
				if l0 >= utLen || l1 >= utLen || l2 >= utLen || l3 >= utLen {
					return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
				}
				g0 := translation[l0]
				g1 := translation[l1]
				g2 := translation[l2]
				g3 := translation[l3]
				if (g0 | g1 | g2 | g3) < 0 {
					return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
				}
				dst[i] = g0
				dst[i+1] = g1
				dst[i+2] = g2
				dst[i+3] = g3
			}
			for ; i < n; i++ {
				local := uint(vals[batch[i]])
				if local >= utLen {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				g := translation[local]
				if g < 0 {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				dst[i] = g
			}
		case 2:
			vals := col.values[:rows*2]
			if hostLittleEndian && rows > 0 && uintptr(unsafe.Pointer(&vals[0]))&1 == 0 {
				u16 := unsafe.Slice((*uint16)(unsafe.Pointer(&vals[0])), rows)
				i := 0
				for ; i+3 < n; i += 4 {
					l0 := uint(u16[batch[i]])
					l1 := uint(u16[batch[i+1]])
					l2 := uint(u16[batch[i+2]])
					l3 := uint(u16[batch[i+3]])
					if l0 >= utLen || l1 >= utLen || l2 >= utLen || l3 >= utLen {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					g0 := translation[l0]
					g1 := translation[l1]
					g2 := translation[l2]
					g3 := translation[l3]
					if (g0 | g1 | g2 | g3) < 0 {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					dst[i] = g0
					dst[i+1] = g1
					dst[i+2] = g2
					dst[i+3] = g3
				}
				for ; i < n; i++ {
					local := uint(u16[batch[i]])
					if local >= utLen {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					g := translation[local]
					if g < 0 {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					dst[i] = g
				}
			} else {
				i := 0
				for ; i+3 < n; i += 4 {
					l0 := uint(binary.LittleEndian.Uint16(vals[batch[i]*2:]))
					l1 := uint(binary.LittleEndian.Uint16(vals[batch[i+1]*2:]))
					l2 := uint(binary.LittleEndian.Uint16(vals[batch[i+2]*2:]))
					l3 := uint(binary.LittleEndian.Uint16(vals[batch[i+3]*2:]))
					if l0 >= utLen || l1 >= utLen || l2 >= utLen || l3 >= utLen {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					g0 := translation[l0]
					g1 := translation[l1]
					g2 := translation[l2]
					g3 := translation[l3]
					if (g0 | g1 | g2 | g3) < 0 {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					dst[i] = g0
					dst[i+1] = g1
					dst[i+2] = g2
					dst[i+3] = g3
				}
				for ; i < n; i++ {
					local := uint(binary.LittleEndian.Uint16(vals[batch[i]*2:]))
					if local >= utLen {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					g := translation[local]
					if g < 0 {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					dst[i] = g
				}
			}
		default:
			vals := col.values[:rows*4]
			if hostLittleEndian && rows > 0 && uintptr(unsafe.Pointer(&vals[0]))&3 == 0 {
				u32 := unsafe.Slice((*uint32)(unsafe.Pointer(&vals[0])), rows)
				i := 0
				for ; i+3 < n; i += 4 {
					l0 := uint(u32[batch[i]])
					l1 := uint(u32[batch[i+1]])
					l2 := uint(u32[batch[i+2]])
					l3 := uint(u32[batch[i+3]])
					if l0 >= utLen || l1 >= utLen || l2 >= utLen || l3 >= utLen {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					g0 := translation[l0]
					g1 := translation[l1]
					g2 := translation[l2]
					g3 := translation[l3]
					if (g0 | g1 | g2 | g3) < 0 {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					dst[i] = g0
					dst[i+1] = g1
					dst[i+2] = g2
					dst[i+3] = g3
				}
				for ; i < n; i++ {
					local := uint(u32[batch[i]])
					if local >= utLen {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					g := translation[local]
					if g < 0 {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					dst[i] = g
				}
			} else {
				i := 0
				for ; i+3 < n; i += 4 {
					l0 := uint(binary.LittleEndian.Uint32(vals[batch[i]*4:]))
					l1 := uint(binary.LittleEndian.Uint32(vals[batch[i+1]*4:]))
					l2 := uint(binary.LittleEndian.Uint32(vals[batch[i+2]*4:]))
					l3 := uint(binary.LittleEndian.Uint32(vals[batch[i+3]*4:]))
					if l0 >= utLen || l1 >= utLen || l2 >= utLen || l3 >= utLen {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					g0 := translation[l0]
					g1 := translation[l1]
					g2 := translation[l2]
					g3 := translation[l3]
					if (g0 | g1 | g2 | g3) < 0 {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					dst[i] = g0
					dst[i+1] = g1
					dst[i+2] = g2
					dst[i+3] = g3
				}
				for ; i < n; i++ {
					local := uint(binary.LittleEndian.Uint32(vals[batch[i]*4:]))
					if local >= utLen {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					g := translation[local]
					if g < 0 {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					dst[i] = g
				}
			}
		}
		return n, nil
	}
	abs := col.absent
	translated := 0
	switch col.codeWidth {
	case 1:
		vals := col.values[:rows]
		i := 0
		for ; i+3 < n; i += 4 {
			r0, r1, r2, r3 := batch[i], batch[i+1], batch[i+2], batch[i+3]
			if (abs[r0>>3]&(uint8(1)<<uint(r0&7)))|
				(abs[r1>>3]&(uint8(1)<<uint(r1&7)))|
				(abs[r2>>3]&(uint8(1)<<uint(r2&7)))|
				(abs[r3>>3]&(uint8(1)<<uint(r3&7))) == 0 {
				l0 := uint(vals[r0])
				l1 := uint(vals[r1])
				l2 := uint(vals[r2])
				l3 := uint(vals[r3])
				if l0 >= utLen || l1 >= utLen || l2 >= utLen || l3 >= utLen {
					return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
				}
				g0 := translation[l0]
				g1 := translation[l1]
				g2 := translation[l2]
				g3 := translation[l3]
				if (g0 | g1 | g2 | g3) < 0 {
					return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
				}
				dst[i] = g0
				dst[i+1] = g1
				dst[i+2] = g2
				dst[i+3] = g3
				translated += 4
				continue
			}
			for k := i; k < i+4; k++ {
				row := batch[k]
				if abs[row>>3]&(uint8(1)<<uint(row&7)) != 0 {
					if emptyGlobal < 0 {
						return 0, errors.New(errPrefix + " has no empty domain")
					}
					dst[k] = emptyGlobal
					continue
				}
				local := uint(vals[row])
				if local >= utLen {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				g := translation[local]
				if g < 0 {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				dst[k] = g
				translated++
			}
		}
		for ; i < n; i++ {
			row := batch[i]
			if abs[row>>3]&(uint8(1)<<uint(row&7)) != 0 {
				if emptyGlobal < 0 {
					return 0, errors.New(errPrefix + " has no empty domain")
				}
				dst[i] = emptyGlobal
				continue
			}
			local := uint(vals[row])
			if local >= utLen {
				return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
			}
			g := translation[local]
			if g < 0 {
				return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
			}
			dst[i] = g
			translated++
		}
	case 2:
		vals := col.values[:rows*2]
		if hostLittleEndian && rows > 0 && uintptr(unsafe.Pointer(&vals[0]))&1 == 0 {
			u16 := unsafe.Slice((*uint16)(unsafe.Pointer(&vals[0])), rows)
			i := 0
			for ; i+3 < n; i += 4 {
				r0, r1, r2, r3 := batch[i], batch[i+1], batch[i+2], batch[i+3]
				if (abs[r0>>3]&(uint8(1)<<uint(r0&7)))|
					(abs[r1>>3]&(uint8(1)<<uint(r1&7)))|
					(abs[r2>>3]&(uint8(1)<<uint(r2&7)))|
					(abs[r3>>3]&(uint8(1)<<uint(r3&7))) == 0 {
					l0 := uint(u16[r0])
					l1 := uint(u16[r1])
					l2 := uint(u16[r2])
					l3 := uint(u16[r3])
					if l0 >= utLen || l1 >= utLen || l2 >= utLen || l3 >= utLen {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					g0 := translation[l0]
					g1 := translation[l1]
					g2 := translation[l2]
					g3 := translation[l3]
					if (g0 | g1 | g2 | g3) < 0 {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					dst[i] = g0
					dst[i+1] = g1
					dst[i+2] = g2
					dst[i+3] = g3
					translated += 4
					continue
				}
				for k := i; k < i+4; k++ {
					row := batch[k]
					if abs[row>>3]&(uint8(1)<<uint(row&7)) != 0 {
						if emptyGlobal < 0 {
							return 0, errors.New(errPrefix + " has no empty domain")
						}
						dst[k] = emptyGlobal
						continue
					}
					local := uint(u16[row])
					if local >= utLen {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					g := translation[local]
					if g < 0 {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					dst[k] = g
					translated++
				}
			}
			for ; i < n; i++ {
				row := batch[i]
				if abs[row>>3]&(uint8(1)<<uint(row&7)) != 0 {
					if emptyGlobal < 0 {
						return 0, errors.New(errPrefix + " has no empty domain")
					}
					dst[i] = emptyGlobal
					continue
				}
				local := uint(u16[row])
				if local >= utLen {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				g := translation[local]
				if g < 0 {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				dst[i] = g
				translated++
			}
		} else {
			i := 0
			for ; i+3 < n; i += 4 {
				r0, r1, r2, r3 := batch[i], batch[i+1], batch[i+2], batch[i+3]
				if (abs[r0>>3]&(uint8(1)<<uint(r0&7)))|
					(abs[r1>>3]&(uint8(1)<<uint(r1&7)))|
					(abs[r2>>3]&(uint8(1)<<uint(r2&7)))|
					(abs[r3>>3]&(uint8(1)<<uint(r3&7))) == 0 {
					l0 := uint(binary.LittleEndian.Uint16(vals[r0*2:]))
					l1 := uint(binary.LittleEndian.Uint16(vals[r1*2:]))
					l2 := uint(binary.LittleEndian.Uint16(vals[r2*2:]))
					l3 := uint(binary.LittleEndian.Uint16(vals[r3*2:]))
					if l0 >= utLen || l1 >= utLen || l2 >= utLen || l3 >= utLen {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					g0 := translation[l0]
					g1 := translation[l1]
					g2 := translation[l2]
					g3 := translation[l3]
					if (g0 | g1 | g2 | g3) < 0 {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					dst[i] = g0
					dst[i+1] = g1
					dst[i+2] = g2
					dst[i+3] = g3
					translated += 4
					continue
				}
				for k := i; k < i+4; k++ {
					row := batch[k]
					if abs[row>>3]&(uint8(1)<<uint(row&7)) != 0 {
						if emptyGlobal < 0 {
							return 0, errors.New(errPrefix + " has no empty domain")
						}
						dst[k] = emptyGlobal
						continue
					}
					local := uint(binary.LittleEndian.Uint16(vals[row*2:]))
					if local >= utLen {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					g := translation[local]
					if g < 0 {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					dst[k] = g
					translated++
				}
			}
			for ; i < n; i++ {
				row := batch[i]
				if abs[row>>3]&(uint8(1)<<uint(row&7)) != 0 {
					if emptyGlobal < 0 {
						return 0, errors.New(errPrefix + " has no empty domain")
					}
					dst[i] = emptyGlobal
					continue
				}
				local := uint(binary.LittleEndian.Uint16(vals[row*2:]))
				if local >= utLen {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				g := translation[local]
				if g < 0 {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				dst[i] = g
				translated++
			}
		}
	default:
		vals := col.values[:rows*4]
		if hostLittleEndian && rows > 0 && uintptr(unsafe.Pointer(&vals[0]))&3 == 0 {
			u32 := unsafe.Slice((*uint32)(unsafe.Pointer(&vals[0])), rows)
			i := 0
			for ; i+3 < n; i += 4 {
				r0, r1, r2, r3 := batch[i], batch[i+1], batch[i+2], batch[i+3]
				if (abs[r0>>3]&(uint8(1)<<uint(r0&7)))|
					(abs[r1>>3]&(uint8(1)<<uint(r1&7)))|
					(abs[r2>>3]&(uint8(1)<<uint(r2&7)))|
					(abs[r3>>3]&(uint8(1)<<uint(r3&7))) == 0 {
					l0 := uint(u32[r0])
					l1 := uint(u32[r1])
					l2 := uint(u32[r2])
					l3 := uint(u32[r3])
					if l0 >= utLen || l1 >= utLen || l2 >= utLen || l3 >= utLen {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					g0 := translation[l0]
					g1 := translation[l1]
					g2 := translation[l2]
					g3 := translation[l3]
					if (g0 | g1 | g2 | g3) < 0 {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					dst[i] = g0
					dst[i+1] = g1
					dst[i+2] = g2
					dst[i+3] = g3
					translated += 4
					continue
				}
				for k := i; k < i+4; k++ {
					row := batch[k]
					if abs[row>>3]&(uint8(1)<<uint(row&7)) != 0 {
						if emptyGlobal < 0 {
							return 0, errors.New(errPrefix + " has no empty domain")
						}
						dst[k] = emptyGlobal
						continue
					}
					local := uint(u32[row])
					if local >= utLen {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					g := translation[local]
					if g < 0 {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					dst[k] = g
					translated++
				}
			}
			for ; i < n; i++ {
				row := batch[i]
				if abs[row>>3]&(uint8(1)<<uint(row&7)) != 0 {
					if emptyGlobal < 0 {
						return 0, errors.New(errPrefix + " has no empty domain")
					}
					dst[i] = emptyGlobal
					continue
				}
				local := uint(u32[row])
				if local >= utLen {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				g := translation[local]
				if g < 0 {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				dst[i] = g
				translated++
			}
		} else {
			i := 0
			for ; i+3 < n; i += 4 {
				r0, r1, r2, r3 := batch[i], batch[i+1], batch[i+2], batch[i+3]
				if (abs[r0>>3]&(uint8(1)<<uint(r0&7)))|
					(abs[r1>>3]&(uint8(1)<<uint(r1&7)))|
					(abs[r2>>3]&(uint8(1)<<uint(r2&7)))|
					(abs[r3>>3]&(uint8(1)<<uint(r3&7))) == 0 {
					l0 := uint(binary.LittleEndian.Uint32(vals[r0*4:]))
					l1 := uint(binary.LittleEndian.Uint32(vals[r1*4:]))
					l2 := uint(binary.LittleEndian.Uint32(vals[r2*4:]))
					l3 := uint(binary.LittleEndian.Uint32(vals[r3*4:]))
					if l0 >= utLen || l1 >= utLen || l2 >= utLen || l3 >= utLen {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					g0 := translation[l0]
					g1 := translation[l1]
					g2 := translation[l2]
					g3 := translation[l3]
					if (g0 | g1 | g2 | g3) < 0 {
						return 0, translateDirectBatchErr(errPrefix, l0, l1, l2, l3, translation)
					}
					dst[i] = g0
					dst[i+1] = g1
					dst[i+2] = g2
					dst[i+3] = g3
					translated += 4
					continue
				}
				for k := i; k < i+4; k++ {
					row := batch[k]
					if abs[row>>3]&(uint8(1)<<uint(row&7)) != 0 {
						if emptyGlobal < 0 {
							return 0, errors.New(errPrefix + " has no empty domain")
						}
						dst[k] = emptyGlobal
						continue
					}
					local := uint(binary.LittleEndian.Uint32(vals[row*4:]))
					if local >= utLen {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					g := translation[local]
					if g < 0 {
						return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
					}
					dst[k] = g
					translated++
				}
			}
			for ; i < n; i++ {
				row := batch[i]
				if abs[row>>3]&(uint8(1)<<uint(row&7)) != 0 {
					if emptyGlobal < 0 {
						return 0, errors.New(errPrefix + " has no empty domain")
					}
					dst[i] = emptyGlobal
					continue
				}
				local := uint(binary.LittleEndian.Uint32(vals[row*4:]))
				if local >= utLen {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				g := translation[local]
				if g < 0 {
					return 0, fmt.Errorf("%s code=%d outside domain", errPrefix, local)
				}
				dst[i] = g
				translated++
			}
		}
	}
	return translated, nil
}

func (r *QueryReadyOperator) mergeFusedWorkerLocal(kind QueryReadyOperatorKind, workers, groups, seenWords int) {
	if workers < 2 || seenWords == 0 {
		return
	}
	mergeWorkers := 1
	if groups >= queryReadyParallelGroupMergeThreshold {
		mergeWorkers = runtime.GOMAXPROCS(0)
		if maxByWords := seenWords / 64; maxByWords < mergeWorkers {
			mergeWorkers = max(1, maxByWords)
		}
	}
	if mergeWorkers < 2 {
		r.mergeFusedWorkerLocalRange(kind, workers, groups, seenWords, 0, seenWords)
		return
	}
	var wg sync.WaitGroup
	wg.Add(mergeWorkers - 1)
	runChunk := func(mw int) {
		if mw != 0 {
			defer wg.Done()
		}
		wordStart := mw * seenWords / mergeWorkers
		wordEnd := (mw + 1) * seenWords / mergeWorkers
		r.mergeFusedWorkerLocalRange(kind, workers, groups, seenWords, wordStart, wordEnd)
	}
	for mw := 1; mw < mergeWorkers; mw++ {
		go runChunk(mw)
	}
	runChunk(0)
	wg.Wait()
}

func (r *QueryReadyOperator) mergeFusedWorkerLocalRange(kind QueryReadyOperatorKind, workers, groups, seenWords, wordStart, wordEnd int) {
	dstSeen := r.seenBits
	dstVals := r.int64Values
	switch kind {
	case QueryReadyOperatorGroupMinInt64:
		for w := 1; w < workers; w++ {
			off := (w - 1) * groups
			seenOff := (w - 1) * seenWords
			wSeen := r.fusedWorkerSeenBuf[seenOff : seenOff+seenWords]
			wVals := r.fusedWorkerValBuf[off : off+groups]
			for wIdx := wordStart; wIdx < wordEnd; wIdx++ {
				word := wSeen[wIdx]
				if word == 0 {
					continue
				}
				dstWord := dstSeen[wIdx]
				base := wIdx << 6
				for word != 0 {
					tz := bits.TrailingZeros64(word)
					bit := uint64(1) << uint(tz)
					word &= word - 1
					g := base + tz
					v := wVals[g]
					if dstWord&bit == 0 {
						dstWord |= bit
						dstVals[g] = v
					} else if v < dstVals[g] {
						dstVals[g] = v
					}
				}
				dstSeen[wIdx] = dstWord
			}
		}
	case QueryReadyOperatorGroupMaxInt64:
		for w := 1; w < workers; w++ {
			off := (w - 1) * groups
			seenOff := (w - 1) * seenWords
			wSeen := r.fusedWorkerSeenBuf[seenOff : seenOff+seenWords]
			wVals := r.fusedWorkerValBuf[off : off+groups]
			for wIdx := wordStart; wIdx < wordEnd; wIdx++ {
				word := wSeen[wIdx]
				if word == 0 {
					continue
				}
				dstWord := dstSeen[wIdx]
				base := wIdx << 6
				for word != 0 {
					tz := bits.TrailingZeros64(word)
					bit := uint64(1) << uint(tz)
					word &= word - 1
					g := base + tz
					v := wVals[g]
					if dstWord&bit == 0 {
						dstWord |= bit
						dstVals[g] = v
					} else if v > dstVals[g] {
						dstVals[g] = v
					}
				}
				dstSeen[wIdx] = dstWord
			}
		}
	case QueryReadyOperatorGroupInt64Span:
		dstMax := r.int64Max
		for w := 1; w < workers; w++ {
			off := (w - 1) * groups
			seenOff := (w - 1) * seenWords
			wSeen := r.fusedWorkerSeenBuf[seenOff : seenOff+seenWords]
			wMin := r.fusedWorkerValBuf[off : off+groups]
			wMax := r.fusedWorkerMaxBuf[off : off+groups]
			for wIdx := wordStart; wIdx < wordEnd; wIdx++ {
				word := wSeen[wIdx]
				if word == 0 {
					continue
				}
				dstWord := dstSeen[wIdx]
				base := wIdx << 6
				for word != 0 {
					tz := bits.TrailingZeros64(word)
					bit := uint64(1) << uint(tz)
					word &= word - 1
					g := base + tz
					lo, hi := wMin[g], wMax[g]
					if dstWord&bit == 0 {
						dstWord |= bit
						dstVals[g] = lo
						dstMax[g] = hi
					} else {
						if lo < dstVals[g] {
							dstVals[g] = lo
						}
						if hi > dstMax[g] {
							dstMax[g] = hi
						}
					}
				}
				dstSeen[wIdx] = dstWord
			}
		}
	}
}

func reduceFusedBatchLocal(
	kind QueryReadyOperatorKind,
	batch []int,
	rows int,
	groupColumn, valueColumn QueryReadyExecutionColumnView,
	groupTranslation []int,
	emptyGlobal int,
	localVals, localMax []int64,
	localSeen []uint64,
) (int, error) {
	valBytes := valueColumn.values[:rows*8]
	if len(groupColumn.absent) == 0 {
		tLen := len(groupTranslation)
		switch groupColumn.codeWidth {
		case 1:
			gVals := groupColumn.values[:rows]
			switch kind {
			case QueryReadyOperatorGroupMinInt64:
				for _, row := range batch {
					local := int(gVals[row])
					if local >= tLen {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					g := groupTranslation[local]
					if g < 0 {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					wIdx := g >> 6
					bit := uint64(1) << uint(g&63)
					if localSeen[wIdx]&bit == 0 {
						localSeen[wIdx] |= bit
						localVals[g] = v
					} else if v < localVals[g] {
						localVals[g] = v
					}
				}
			case QueryReadyOperatorGroupMaxInt64:
				for _, row := range batch {
					local := int(gVals[row])
					if local >= tLen {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					g := groupTranslation[local]
					if g < 0 {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					wIdx := g >> 6
					bit := uint64(1) << uint(g&63)
					if localSeen[wIdx]&bit == 0 {
						localSeen[wIdx] |= bit
						localVals[g] = v
					} else if v > localVals[g] {
						localVals[g] = v
					}
				}
			case QueryReadyOperatorGroupInt64Span:
				for _, row := range batch {
					local := int(gVals[row])
					if local >= tLen {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					g := groupTranslation[local]
					if g < 0 {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					wIdx := g >> 6
					bit := uint64(1) << uint(g&63)
					if localSeen[wIdx]&bit == 0 {
						localSeen[wIdx] |= bit
						localVals[g] = v
						localMax[g] = v
					} else {
						if v < localVals[g] {
							localVals[g] = v
						}
						if v > localMax[g] {
							localMax[g] = v
						}
					}
				}
			}
			return len(batch), nil
		case 2:
			gVals := groupColumn.values[:rows*2]
			switch kind {
			case QueryReadyOperatorGroupMinInt64:
				for _, row := range batch {
					local := int(binary.LittleEndian.Uint16(gVals[row*2:]))
					if local >= tLen {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					g := groupTranslation[local]
					if g < 0 {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					wIdx := g >> 6
					bit := uint64(1) << uint(g&63)
					if localSeen[wIdx]&bit == 0 {
						localSeen[wIdx] |= bit
						localVals[g] = v
					} else if v < localVals[g] {
						localVals[g] = v
					}
				}
			case QueryReadyOperatorGroupMaxInt64:
				for _, row := range batch {
					local := int(binary.LittleEndian.Uint16(gVals[row*2:]))
					if local >= tLen {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					g := groupTranslation[local]
					if g < 0 {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					wIdx := g >> 6
					bit := uint64(1) << uint(g&63)
					if localSeen[wIdx]&bit == 0 {
						localSeen[wIdx] |= bit
						localVals[g] = v
					} else if v > localVals[g] {
						localVals[g] = v
					}
				}
			case QueryReadyOperatorGroupInt64Span:
				for _, row := range batch {
					local := int(binary.LittleEndian.Uint16(gVals[row*2:]))
					if local >= tLen {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					g := groupTranslation[local]
					if g < 0 {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					wIdx := g >> 6
					bit := uint64(1) << uint(g&63)
					if localSeen[wIdx]&bit == 0 {
						localSeen[wIdx] |= bit
						localVals[g] = v
						localMax[g] = v
					} else {
						if v < localVals[g] {
							localVals[g] = v
						}
						if v > localMax[g] {
							localMax[g] = v
						}
					}
				}
			}
			return len(batch), nil
		default:
			gVals := groupColumn.values[:rows*4]
			switch kind {
			case QueryReadyOperatorGroupMinInt64:
				for _, row := range batch {
					local := binary.LittleEndian.Uint32(gVals[row*4:])
					if int(local) >= tLen {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					g := groupTranslation[local]
					if g < 0 {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					wIdx := g >> 6
					bit := uint64(1) << uint(g&63)
					if localSeen[wIdx]&bit == 0 {
						localSeen[wIdx] |= bit
						localVals[g] = v
					} else if v < localVals[g] {
						localVals[g] = v
					}
				}
			case QueryReadyOperatorGroupMaxInt64:
				for _, row := range batch {
					local := binary.LittleEndian.Uint32(gVals[row*4:])
					if int(local) >= tLen {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					g := groupTranslation[local]
					if g < 0 {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					wIdx := g >> 6
					bit := uint64(1) << uint(g&63)
					if localSeen[wIdx]&bit == 0 {
						localSeen[wIdx] |= bit
						localVals[g] = v
					} else if v > localVals[g] {
						localVals[g] = v
					}
				}
			case QueryReadyOperatorGroupInt64Span:
				for _, row := range batch {
					local := binary.LittleEndian.Uint32(gVals[row*4:])
					if int(local) >= tLen {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					g := groupTranslation[local]
					if g < 0 {
						return 0, fmt.Errorf("typedcolumn: query-ready fused direct group code=%d outside domain", local)
					}
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					wIdx := g >> 6
					bit := uint64(1) << uint(g&63)
					if localSeen[wIdx]&bit == 0 {
						localSeen[wIdx] |= bit
						localVals[g] = v
						localMax[g] = v
					} else {
						if v < localVals[g] {
							localVals[g] = v
						}
						if v > localMax[g] {
							localMax[g] = v
						}
					}
				}
			}
			return len(batch), nil
		}
	}
	var groupsBuf [queryReadyDirectMatchBatchSize]int
	translated, err := translateDirectBatch(batch, rows, groupColumn, groupTranslation, emptyGlobal, groupsBuf[:len(batch)], "typedcolumn: query-ready fused direct group")
	if err != nil {
		return 0, err
	}
	switch kind {
	case QueryReadyOperatorGroupMinInt64:
		for i, row := range batch {
			g := groupsBuf[i]
			v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
			wIdx := g >> 6
			bit := uint64(1) << uint(g&63)
			if localSeen[wIdx]&bit == 0 {
				localSeen[wIdx] |= bit
				localVals[g] = v
			} else if v < localVals[g] {
				localVals[g] = v
			}
		}
	case QueryReadyOperatorGroupMaxInt64:
		for i, row := range batch {
			g := groupsBuf[i]
			v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
			wIdx := g >> 6
			bit := uint64(1) << uint(g&63)
			if localSeen[wIdx]&bit == 0 {
				localSeen[wIdx] |= bit
				localVals[g] = v
			} else if v > localVals[g] {
				localVals[g] = v
			}
		}
	case QueryReadyOperatorGroupInt64Span:
		for i, row := range batch {
			g := groupsBuf[i]
			v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
			wIdx := g >> 6
			bit := uint64(1) << uint(g&63)
			if localSeen[wIdx]&bit == 0 {
				localSeen[wIdx] |= bit
				localVals[g] = v
				localMax[g] = v
			} else {
				if v < localVals[g] {
					localVals[g] = v
				}
				if v > localMax[g] {
					localMax[g] = v
				}
			}
		}
	}
	return translated, nil
}

func (r *QueryReadyOperator) resetFusedAtomic(kind QueryReadyOperatorKind, workers, groups int) {
	if groups == 0 {
		return
	}
	initWorkers := 1
	if groups >= queryReadyParallelGroupMergeThreshold && workers > 1 {
		initWorkers = min(workers, groups/4096)
		if initWorkers < 1 {
			initWorkers = 1
		}
	}
	initRange := func(start, end int) {
		seen := r.fusedSeen[start:end]
		for i := range seen {
			seen[i].Store(false)
		}
		if kind != QueryReadyOperatorGroupMaxInt64 {
			mins := r.fusedMin[start:end]
			for i := range mins {
				mins[i].Store(math.MaxInt64)
			}
		}
		if kind != QueryReadyOperatorGroupMinInt64 {
			maxs := r.fusedMax[start:end]
			for i := range maxs {
				maxs[i].Store(math.MinInt64)
			}
		}
	}
	if initWorkers < 2 {
		initRange(0, groups)
		return
	}
	var wg sync.WaitGroup
	wg.Add(initWorkers - 1)
	runChunk := func(w int) {
		if w != 0 {
			defer wg.Done()
		}
		start := w * groups / initWorkers
		end := (w + 1) * groups / initWorkers
		initRange(start, end)
	}
	for w := 1; w < initWorkers; w++ {
		go runChunk(w)
	}
	runChunk(0)
	wg.Wait()
}

func (r *QueryReadyOperator) finalizeFusedAtomic(kind QueryReadyOperatorKind, workers, groups, seenWords int) {
	if groups == 0 || seenWords == 0 {
		return
	}
	finWorkers := 1
	if groups >= queryReadyParallelGroupMergeThreshold && workers > 1 {
		finWorkers = min(workers, seenWords/64)
		if finWorkers < 1 {
			finWorkers = 1
		}
	}
	if finWorkers < 2 {
		r.finalizeFusedAtomicRange(kind, groups, 0, seenWords)
		return
	}
	var wg sync.WaitGroup
	wg.Add(finWorkers - 1)
	runChunk := func(w int) {
		if w != 0 {
			defer wg.Done()
		}
		wordStart := w * seenWords / finWorkers
		wordEnd := (w + 1) * seenWords / finWorkers
		r.finalizeFusedAtomicRange(kind, groups, wordStart, wordEnd)
	}
	for w := 1; w < finWorkers; w++ {
		go runChunk(w)
	}
	runChunk(0)
	wg.Wait()
}

func (r *QueryReadyOperator) finalizeFusedAtomicRange(kind QueryReadyOperatorKind, groups, wordStart, wordEnd int) {
	fusedSeen := r.fusedSeen
	dstSeen := r.seenBits
	dstVals := r.int64Values
	switch kind {
	case QueryReadyOperatorGroupMinInt64:
		fusedMin := r.fusedMin
		for wIdx := wordStart; wIdx < wordEnd; wIdx++ {
			base := wIdx << 6
			end := min(base+64, groups)
			var word uint64
			for g := base; g < end; g++ {
				if fusedSeen[g].Load() {
					word |= uint64(1) << uint(g-base)
					dstVals[g] = fusedMin[g].Load()
				}
			}
			if word != 0 {
				dstSeen[wIdx] = word
			}
		}
	case QueryReadyOperatorGroupMaxInt64:
		fusedMax := r.fusedMax
		for wIdx := wordStart; wIdx < wordEnd; wIdx++ {
			base := wIdx << 6
			end := min(base+64, groups)
			var word uint64
			for g := base; g < end; g++ {
				if fusedSeen[g].Load() {
					word |= uint64(1) << uint(g-base)
					dstVals[g] = fusedMax[g].Load()
				}
			}
			if word != 0 {
				dstSeen[wIdx] = word
			}
		}
	case QueryReadyOperatorGroupInt64Span:
		fusedMin := r.fusedMin
		fusedMax := r.fusedMax
		dstMax := r.int64Max
		for wIdx := wordStart; wIdx < wordEnd; wIdx++ {
			base := wIdx << 6
			end := min(base+64, groups)
			var word uint64
			for g := base; g < end; g++ {
				if fusedSeen[g].Load() {
					word |= uint64(1) << uint(g-base)
					dstVals[g] = fusedMin[g].Load()
					dstMax[g] = fusedMax[g].Load()
				}
			}
			if word != 0 {
				dstSeen[wIdx] = word
			}
		}
	}
}

func (r *QueryReadyOperator) reduceFusedBatchAtomic(
	kind QueryReadyOperatorKind,
	batch []int,
	rows int,
	groupColumn, valueColumn QueryReadyExecutionColumnView,
	groupTranslation []int,
	emptyGlobal int,
) (int, error) {
	var groupsBuf [queryReadyDirectMatchBatchSize]int
	translated, err := translateDirectBatch(batch, rows, groupColumn, groupTranslation, emptyGlobal, groupsBuf[:len(batch)], "typedcolumn: query-ready fused direct group")
	if err != nil {
		return 0, err
	}
	valBytes := valueColumn.values[:rows*8]
	fusedSeen := r.fusedSeen
	switch kind {
	case QueryReadyOperatorGroupMinInt64:
		fusedMin := r.fusedMin
		for i, row := range batch {
			g := groupsBuf[i]
			v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
			if !fusedSeen[g].Load() {
				fusedSeen[g].Store(true)
			}
			if cur := fusedMin[g].Load(); v < cur {
				atomicMinInt64From(&fusedMin[g], cur, v)
			}
		}
	case QueryReadyOperatorGroupMaxInt64:
		fusedMax := r.fusedMax
		for i, row := range batch {
			g := groupsBuf[i]
			v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
			if !fusedSeen[g].Load() {
				fusedSeen[g].Store(true)
			}
			if cur := fusedMax[g].Load(); v > cur {
				atomicMaxInt64From(&fusedMax[g], cur, v)
			}
		}
	case QueryReadyOperatorGroupInt64Span:
		fusedMin := r.fusedMin
		fusedMax := r.fusedMax
		for i, row := range batch {
			g := groupsBuf[i]
			v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
			if !fusedSeen[g].Load() {
				fusedSeen[g].Store(true)
			}
			if cur := fusedMin[g].Load(); v < cur {
				atomicMinInt64From(&fusedMin[g], cur, v)
			}
			if cur := fusedMax[g].Load(); v > cur {
				atomicMaxInt64From(&fusedMax[g], cur, v)
			}
		}
	}
	return translated, nil
}

func atomicMinInt64From(cell *atomic.Int64, current, value int64) {
	for value < current {
		if cell.CompareAndSwap(current, value) {
			return
		}
		current = cell.Load()
	}
}

func atomicMaxInt64From(cell *atomic.Int64, current, value int64) {
	for value > current {
		if cell.CompareAndSwap(current, value) {
			return
		}
		current = cell.Load()
	}
}

func (r *QueryReadyOperator) selectDirectRows(partIndex int, part *queryReadyExecutionPart, rows int) error {
	if cap(r.matchedRows) < rows {
		capHint := r.maxVisibleRows
		if capHint < rows {
			capHint = rows
		}
		r.matchedRows = make([]int, 0, capHint)
	} else {
		r.matchedRows = r.matchedRows[:0]
	}
	fast8 := len(part.predicates) == len(r.predicates) && len(part.predicates) > 0 && len(part.predicates) <= 3
	if fast8 {
		for index := range part.predicates {
			predicate := &part.predicates[index]
			if predicate.allowed8 == nil || len(predicate.column.values) < rows {
				fast8 = false
				break
			}
		}
	}
	if fast8 {
		switch len(part.predicates) {
		case 1:
			p0 := &part.predicates[0]
			for row := range p0.column.values[:rows] {
				if p0.matches8(row) {
					r.matchedRows = append(r.matchedRows, row)
				}
			}
		case 2:
			p0, p1 := &part.predicates[0], &part.predicates[1]
			for row := range p0.column.values[:rows] {
				if p0.matches8(row) && p1.matches8(row) {
					r.matchedRows = append(r.matchedRows, row)
				}
			}
		case 3:
			p0, p1, p2 := &part.predicates[0], &part.predicates[1], &part.predicates[2]
			for row := range p0.column.values[:rows] {
				if p0.matches8(row) && p1.matches8(row) && p2.matches8(row) {
					r.matchedRows = append(r.matchedRows, row)
				}
			}
		}
		return nil
	}
	for row := 0; row < rows; row++ {
		matched, err := r.directRowMatches(partIndex, part, row)
		if err != nil {
			return err
		}
		if matched {
			r.matchedRows = append(r.matchedRows, row)
		}
	}
	return nil
}

func (r *QueryReadyOperator) directRowMatches(partIndex int, part *queryReadyExecutionPart, row int) (bool, error) {
	for predicateIndex := range r.predicates {
		predicate := &r.predicates[predicateIndex]
		column := part.direct[predicate.projected]
		if column.absentAtUnchecked(row) {
			if predicate.domain.emptyGlobal < 0 || !predicate.allowed[predicate.domain.emptyGlobal] {
				return false, nil
			}
			continue
		}
		local := column.codeAtUnchecked(row)
		if partIndex < 0 || partIndex >= len(predicate.domain.byPart) || uint64(local) >= uint64(len(predicate.domain.byPart[partIndex])) {
			return false, fmt.Errorf("typedcolumn: query-ready direct predicate code=%d outside domain", local)
		}
		global := predicate.domain.byPart[partIndex][local]
		if global < 0 || global >= len(predicate.allowed) || !predicate.allowed[global] {
			return false, nil
		}
	}
	return true, nil
}

func (r *QueryReadyOperator) reduceDirectPart(partIndex int, part *queryReadyExecutionPart, rows int, selected []int, expressionSum *int64, stats *QueryReadyExecutionStats) error {
	rowAt := func(index int) int {
		if selected == nil {
			return index
		}
		return selected[index]
	}
	selectedRows := rows
	if selected != nil {
		selectedRows = len(selected)
	}
	switch r.request.Kind {
	case QueryReadyOperatorSumSecondOfDaySquare:
		column := part.direct[r.valueProjected]
		for index := 0; index < selectedRows; index++ {
			seconds := floorUnixSeconds(column.int64AtUnchecked(rowAt(index)))
			secondOfDay := seconds % 86_400
			if secondOfDay < 0 {
				secondOfDay += 86_400
			}
			term := secondOfDay * secondOfDay
			if *expressionSum > math.MaxInt64-term {
				return fmt.Errorf("typedcolumn: query-ready second-of-day square sum overflow current=%d value=%d", *expressionSum, term)
			}
			*expressionSum += term
		}
		return nil
	case QueryReadyOperatorHourCount:
		column := part.direct[r.valueProjected]
		for index := 0; index < selectedRows; index++ {
			secondOfDay := floorUnixSeconds(column.int64AtUnchecked(rowAt(index))) % 86_400
			if secondOfDay < 0 {
				secondOfDay += 86_400
			}
			r.hourCounts[int(secondOfDay/3_600)]++
		}
		return nil
	}
	groupColumn := part.direct[r.groupProjected]
	groupTranslation := r.groupDomain.byPart[partIndex]
	if r.request.Kind == QueryReadyOperatorGroupCount && selected == nil && groupColumn.codeWidth == 1 {
		values := groupColumn.values[:rows]
		for row, localCode := range values {
			group := r.groupDomain.emptyGlobal
			if !groupColumn.absentAtUnchecked(row) {
				if int(localCode) >= len(groupTranslation) || groupTranslation[localCode] < 0 {
					return fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", localCode)
				}
				group = groupTranslation[localCode]
				stats.CodeTranslations++
			} else if group < 0 {
				return errors.New("typedcolumn: query-ready direct nullable group has no empty domain")
			}
			r.counts[group]++
		}
		return nil
	}
	for index := 0; index < selectedRows; index++ {
		row := rowAt(index)
		group := r.groupDomain.emptyGlobal
		if !groupColumn.absentAtUnchecked(row) {
			local := groupColumn.codeAtUnchecked(row)
			if int(local) >= len(groupTranslation) || groupTranslation[local] < 0 {
				return fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", local)
			}
			group = groupTranslation[local]
			stats.CodeTranslations++
		} else if group < 0 {
			return errors.New("typedcolumn: query-ready direct nullable group has no empty domain")
		}
		switch r.request.Kind {
		case QueryReadyOperatorGroupCount:
			r.counts[group]++
		case QueryReadyOperatorGroupCountDistinct, QueryReadyOperatorGroupCountAndDistinct:
			distinctColumn := part.direct[r.distinctProjected]
			distinct := r.distinctDomain.emptyGlobal
			if !distinctColumn.absentAtUnchecked(row) {
				local := distinctColumn.codeAtUnchecked(row)
				translation := r.distinctDomain.byPart[partIndex]
				if int(local) >= len(translation) || translation[local] < 0 {
					return fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", local)
				}
				distinct = translation[local]
				stats.CodeTranslations++
			} else if distinct < 0 {
				return errors.New("typedcolumn: query-ready direct nullable distinct has no empty domain")
			}
			r.counts[group]++
			cell := group*r.distinctDomain.len() + distinct
			r.distinctBits[cell/64] |= uint64(1) << uint(cell%64)
		case QueryReadyOperatorGroupHourCount:
			secondOfDay := floorUnixSeconds(part.direct[r.valueProjected].int64AtUnchecked(row)) % 86_400
			if secondOfDay < 0 {
				secondOfDay += 86_400
			}
			r.hourCounts[group*24+int(secondOfDay/3_600)]++
		case QueryReadyOperatorGroupMinInt64:
			value := part.direct[r.valueProjected].int64AtUnchecked(row)
			wIdx, bit := group>>6, uint64(1)<<uint(group&63)
			if r.seenBits[wIdx]&bit == 0 {
				r.int64Values[group] = value
				r.seenBits[wIdx] |= bit
			} else if value < r.int64Values[group] {
				r.int64Values[group] = value
			}
		case QueryReadyOperatorGroupMaxInt64:
			value := part.direct[r.valueProjected].int64AtUnchecked(row)
			wIdx, bit := group>>6, uint64(1)<<uint(group&63)
			if r.seenBits[wIdx]&bit == 0 {
				r.int64Values[group] = value
				r.seenBits[wIdx] |= bit
			} else if value > r.int64Values[group] {
				r.int64Values[group] = value
			}
		case QueryReadyOperatorGroupSumInt64:
			value := part.direct[r.valueProjected].int64AtUnchecked(row)
			wIdx, bit := group>>6, uint64(1)<<uint(group&63)
			if r.seenBits[wIdx]&bit == 0 {
				r.int64Values[group] = value
				r.seenBits[wIdx] |= bit
			} else {
				next, ok := addCheckedInt64(r.int64Values[group], value)
				if !ok {
					return ErrQueryReadyInt64SumOverflow
				}
				r.int64Values[group] = next
			}
		case QueryReadyOperatorGroupInt64Span:
			value := part.direct[r.valueProjected].int64AtUnchecked(row)
			wIdx, bit := group>>6, uint64(1)<<uint(group&63)
			if r.seenBits[wIdx]&bit == 0 {
				r.int64Values[group], r.int64Max[group] = value, value
				r.seenBits[wIdx] |= bit
			} else {
				if value < r.int64Values[group] {
					r.int64Values[group] = value
				}
				if value > r.int64Max[group] {
					r.int64Max[group] = value
				}
			}
		}
	}
	return nil
}

func (r *QueryReadyOperator) rowMatches(partIndex int, part *queryReadyExecutionPart, row int, stats *QueryReadyExecutionStats) (bool, error) {
	for _, predicate := range r.predicates {
		if r.rowAbsent(part, predicate.projected, row) {
			if predicate.domain.emptyGlobal < 0 || !predicate.allowed[predicate.domain.emptyGlobal] {
				return false, nil
			}
			continue
		}
		local := part.values[predicate.projected][row]
		if local < 0 || int(local) >= len(predicate.domain.byPart[partIndex]) || predicate.domain.byPart[partIndex][local] < 0 {
			return false, fmt.Errorf("typedcolumn: query-ready predicate code=%d outside domain", local)
		}
		global := predicate.domain.byPart[partIndex][local]
		stats.CodeTranslations++
		if !predicate.allowed[global] {
			return false, nil
		}
	}
	return true, nil
}

func (r *QueryReadyOperator) globalCode(domain queryReadyExecutionDomain, partIndex int, local int64, stats *QueryReadyExecutionStats) (int, error) {
	if local < 0 || partIndex < 0 || partIndex >= len(domain.byPart) || int(local) >= len(domain.byPart[partIndex]) || domain.byPart[partIndex][local] < 0 {
		return 0, fmt.Errorf("typedcolumn: query-ready local code=%d outside domain", local)
	}
	stats.CodeTranslations++
	return domain.byPart[partIndex][local], nil
}

func (r *QueryReadyOperator) globalCodeForRow(domain queryReadyExecutionDomain, partIndex int, part *queryReadyExecutionPart, projected, row int, stats *QueryReadyExecutionStats) (int, error) {
	if r.rowAbsent(part, projected, row) {
		if domain.emptyGlobal < 0 {
			return 0, errors.New("typedcolumn: query-ready nullable row has no empty semantic domain")
		}
		return domain.emptyGlobal, nil
	}
	return r.globalCode(domain, partIndex, part.values[projected][row], stats)
}

func (r *QueryReadyOperator) rowAbsent(part *queryReadyExecutionPart, projected, row int) bool {
	return len(part.nulls[projected]) != 0 && (part.nulls[projected][row] || part.defaults[projected][row])
}

func (r *QueryReadyOperator) reduceRow(partIndex int, part *queryReadyExecutionPart, row int, expressionSum *int64, stats *QueryReadyExecutionStats) error {
	if r.request.Kind == QueryReadyOperatorSumSecondOfDaySquare {
		seconds := floorUnixSeconds(part.values[r.valueProjected][row])
		secondOfDay := seconds % 86_400
		if secondOfDay < 0 {
			secondOfDay += 86_400
		}
		term := secondOfDay * secondOfDay
		if *expressionSum > math.MaxInt64-term {
			return fmt.Errorf("typedcolumn: query-ready second-of-day square sum overflow current=%d value=%d", *expressionSum, term)
		}
		*expressionSum += term
		return nil
	}
	if r.request.Kind == QueryReadyOperatorHourCount {
		secondOfDay := floorUnixSeconds(part.values[r.valueProjected][row]) % 86_400
		if secondOfDay < 0 {
			secondOfDay += 86_400
		}
		r.hourCounts[int(secondOfDay/3_600)]++
		return nil
	}
	group, err := r.globalCodeForRow(r.groupDomain, partIndex, part, r.groupProjected, row, stats)
	if err != nil {
		return err
	}
	switch r.request.Kind {
	case QueryReadyOperatorGroupCount:
		r.counts[group]++
	case QueryReadyOperatorGroupCountDistinct, QueryReadyOperatorGroupCountAndDistinct:
		distinct, err := r.globalCodeForRow(r.distinctDomain, partIndex, part, r.distinctProjected, row, stats)
		if err != nil {
			return err
		}
		r.counts[group]++
		cell := group*r.distinctDomain.len() + distinct
		r.distinctBits[cell/64] |= uint64(1) << uint(cell%64)
	case QueryReadyOperatorGroupHourCount:
		secondOfDay := floorUnixSeconds(part.values[r.valueProjected][row]) % 86_400
		if secondOfDay < 0 {
			secondOfDay += 86_400
		}
		hour := int(secondOfDay / 3_600)
		r.hourCounts[group*24+hour]++
	case QueryReadyOperatorGroupMinInt64:
		value := part.values[r.valueProjected][row]
		wIdx, bit := group>>6, uint64(1)<<uint(group&63)
		if r.seenBits[wIdx]&bit == 0 {
			r.int64Values[group] = value
			r.seenBits[wIdx] |= bit
		} else if value < r.int64Values[group] {
			r.int64Values[group] = value
		}
	case QueryReadyOperatorGroupMaxInt64:
		value := part.values[r.valueProjected][row]
		wIdx, bit := group>>6, uint64(1)<<uint(group&63)
		if r.seenBits[wIdx]&bit == 0 {
			r.int64Values[group] = value
			r.seenBits[wIdx] |= bit
		} else if value > r.int64Values[group] {
			r.int64Values[group] = value
		}
	case QueryReadyOperatorGroupSumInt64:
		value := part.values[r.valueProjected][row]
		wIdx, bit := group>>6, uint64(1)<<uint(group&63)
		if r.seenBits[wIdx]&bit == 0 {
			r.int64Values[group] = value
			r.seenBits[wIdx] |= bit
		} else {
			next, ok := addCheckedInt64(r.int64Values[group], value)
			if !ok {
				return ErrQueryReadyInt64SumOverflow
			}
			r.int64Values[group] = next
		}
	case QueryReadyOperatorGroupInt64Span:
		value := part.values[r.valueProjected][row]
		wIdx, bit := group>>6, uint64(1)<<uint(group&63)
		if r.seenBits[wIdx]&bit == 0 {
			r.int64Values[group], r.int64Max[group] = value, value
			r.seenBits[wIdx] |= bit
		} else {
			if value < r.int64Values[group] {
				r.int64Values[group] = value
			}
			if value > r.int64Max[group] {
				r.int64Max[group] = value
			}
		}
	}
	return nil
}

func floorUnixSeconds(micros int64) int64 {
	seconds := micros / 1_000_000
	if micros < 0 && micros%1_000_000 != 0 {
		seconds--
	}
	return seconds
}

func (r *QueryReadyOperator) shapeGroups(expressionSum int64, stats *QueryReadyExecutionStats) error {
	groupsConsidered := 0
	skipEmpty := r.request.SkipEmptyGroupKey
	emptyGlobal := r.groupDomain.emptyGlobal
	switch r.request.Kind {
	case QueryReadyOperatorGroupCount:
		for group, count := range r.counts {
			if count != 0 {
				if skipEmpty && group == emptyGlobal {
					continue
				}
				r.resultGroups = append(r.resultGroups, QueryReadyOperatorGroup{Key: r.groupDomain.valueAt(group), Count: count})
			}
		}
	case QueryReadyOperatorGroupCountDistinct, QueryReadyOperatorGroupCountAndDistinct:
		cardinality := r.distinctDomain.len()
		for group, count := range r.counts {
			if count == 0 {
				continue
			}
			if skipEmpty && group == emptyGlobal {
				continue
			}
			var distinct int
			if r.useDistinctCounts {
				distinct = r.distinctCounts[group]
			} else {
				distinct = countBitRange(r.distinctBits, group*cardinality, cardinality)
			}
			groupResult := QueryReadyOperatorGroup{Key: r.groupDomain.valueAt(group), Count: count, DistinctCount: distinct}
			if r.request.Kind == QueryReadyOperatorGroupCountDistinct {
				groupResult.Count, groupResult.DistinctCount = distinct, 0
			}
			r.resultGroups = append(r.resultGroups, groupResult)
		}
	case QueryReadyOperatorHourCount:
		for hour, count := range r.hourCounts {
			if count != 0 {
				r.resultGroups = append(r.resultGroups, QueryReadyOperatorGroup{Hour: hour, Count: count})
			}
		}
	case QueryReadyOperatorGroupHourCount:
		for group := 0; group < r.groupDomain.len(); group++ {
			if skipEmpty && group == emptyGlobal {
				continue
			}
			key := r.groupDomain.valueAt(group)
			for hour := 0; hour < 24; hour++ {
				if count := r.hourCounts[group*24+hour]; count != 0 {
					r.resultGroups = append(r.resultGroups, QueryReadyOperatorGroup{Key: key, Hour: hour, Count: count})
				}
			}
		}
	case QueryReadyOperatorGroupMinInt64, QueryReadyOperatorGroupMaxInt64, QueryReadyOperatorGroupSumInt64:
		if r.usesBoundedTopKShape() {
			groupsConsidered = r.shapeBoundedTopKInt64(false)
		} else {
			skipEmpty := r.request.SkipEmptyGroupKey
			emptyGlobal := r.groupDomain.emptyGlobal
			for wIdx, word := range r.seenBits {
				base := wIdx << 6
				for word != 0 {
					tz := bits.TrailingZeros64(word)
					word &= word - 1
					group := base + tz
					if skipEmpty && group == emptyGlobal {
						continue
					}
					r.resultGroups = append(r.resultGroups, QueryReadyOperatorGroup{Key: r.groupDomain.valueAt(group), Int64: r.int64Values[group]})
				}
			}
		}
	case QueryReadyOperatorGroupInt64Span:
		if r.usesBoundedTopKShape() {
			var err error
			groupsConsidered, err = r.shapeBoundedTopKSpan()
			if err != nil {
				return err
			}
		} else {
			skipEmpty := r.request.SkipEmptyGroupKey
			emptyGlobal := r.groupDomain.emptyGlobal
			for wIdx, word := range r.seenBits {
				base := wIdx << 6
				for word != 0 {
					tz := bits.TrailingZeros64(word)
					word &= word - 1
					group := base + tz
					if skipEmpty && group == emptyGlobal {
						continue
					}
					minimum, maximum := r.int64Values[group], r.int64Max[group]
					if minimum < 0 && maximum > math.MaxInt64+minimum {
						return fmt.Errorf("typedcolumn: query-ready int64 span overflow minimum=%d maximum=%d", minimum, maximum)
					}
					r.resultGroups = append(r.resultGroups, QueryReadyOperatorGroup{Key: r.groupDomain.valueAt(group), Int64: maximum - minimum})
				}
			}
		}
	case QueryReadyOperatorSumSecondOfDaySquare:
		if stats.RowsMatched > 0 {
			r.resultGroups = append(r.resultGroups, QueryReadyOperatorGroup{Count: stats.RowsMatched, Int64: expressionSum})
		}
	}
	if r.usesBoundedTopKShape() {
		stats.GroupsConsidered = groupsConsidered
	} else {
		stats.GroupsConsidered = len(r.resultGroups)
	}
	return nil
}

func (r *QueryReadyOperator) usesBoundedTopKShape() bool {
	if r == nil || r.request.TopK <= 0 {
		return false
	}
	switch r.request.Kind {
	case QueryReadyOperatorGroupMinInt64, QueryReadyOperatorGroupMaxInt64, QueryReadyOperatorGroupSumInt64, QueryReadyOperatorGroupInt64Span:
		return true
	default:
		return false
	}
}

func (r *QueryReadyOperator) shapeBoundedTopKInt64(_ bool) int {
	seenWords := len(r.seenBits)
	if seenWords == 0 {
		return 0
	}
	shapeWorkers := 1
	if len(r.int64Values) >= queryReadyParallelGroupMergeThreshold {
		shapeWorkers = runtime.GOMAXPROCS(0)
		if maxByWords := seenWords / 64; maxByWords < shapeWorkers {
			shapeWorkers = max(1, maxByWords)
		}
	}
	topK := r.request.TopK
	desc := r.request.Order == QueryReadyOrderInt64Desc
	skipEmpty := r.request.SkipEmptyGroupKey
	emptyGlobal := r.groupDomain.emptyGlobal
	if shapeWorkers < 2 {
		considered := 0
		for wIdx, word := range r.seenBits {
			if word == 0 {
				continue
			}
			base := wIdx << 6
			for word != 0 {
				tz := bits.TrailingZeros64(word)
				word &= word - 1
				group := base + tz
				if skipEmpty && group == emptyGlobal {
					continue
				}
				val := r.int64Values[group]
				considered++
				if len(r.resultGroups) == topK {
					worst := r.resultGroups[topK-1].Int64
					if (desc && val < worst) || (!desc && val > worst) {
						continue
					}
				}
				r.insertBoundedTopK(QueryReadyOperatorGroup{Key: r.groupDomain.valueAt(group), Int64: val})
			}
		}
		return considered
	}
	workerTops := make([][]QueryReadyOperatorGroup, shapeWorkers)
	workerConsidered := make([]int, shapeWorkers)
	var wg sync.WaitGroup
	wg.Add(shapeWorkers - 1)
	runChunk := func(w int) {
		if w != 0 {
			defer wg.Done()
		}
		wordStart := w * seenWords / shapeWorkers
		wordEnd := (w + 1) * seenWords / shapeWorkers
		seenBits := r.seenBits
		chunkSeen := 0
		for wIdx := wordStart; wIdx < wordEnd; wIdx++ {
			if word := seenBits[wIdx]; word != 0 {
				chunkSeen += bits.OnesCount64(word)
			}
		}
		if chunkSeen == 0 {
			return
		}
		localTop := make([]QueryReadyOperatorGroup, 0, min(topK, chunkSeen))
		considered := 0
		vals := r.int64Values
		for wIdx := wordStart; wIdx < wordEnd; wIdx++ {
			word := seenBits[wIdx]
			if word == 0 {
				continue
			}
			base := wIdx << 6
			for word != 0 {
				tz := bits.TrailingZeros64(word)
				word &= word - 1
				group := base + tz
				if skipEmpty && group == emptyGlobal {
					continue
				}
				val := vals[group]
				considered++
				if len(localTop) == topK {
					worst := localTop[topK-1].Int64
					if (desc && val < worst) || (!desc && val > worst) {
						continue
					}
				}
				localTop = r.insertBoundedTopKInto(localTop, QueryReadyOperatorGroup{Key: r.groupDomain.valueAt(group), Int64: val})
			}
		}
		workerTops[w] = localTop
		workerConsidered[w] = considered
	}
	for w := 1; w < shapeWorkers; w++ {
		go runChunk(w)
	}
	runChunk(0)
	wg.Wait()
	totalConsidered := 0
	for w := 0; w < shapeWorkers; w++ {
		totalConsidered += workerConsidered[w]
		for _, candidate := range workerTops[w] {
			r.insertBoundedTopK(candidate)
		}
	}
	return totalConsidered
}

func (r *QueryReadyOperator) shapeBoundedTopKSpan() (int, error) {
	seenWords := len(r.seenBits)
	if seenWords == 0 {
		return 0, nil
	}
	shapeWorkers := 1
	if len(r.int64Values) >= queryReadyParallelGroupMergeThreshold {
		shapeWorkers = runtime.GOMAXPROCS(0)
		if maxByWords := seenWords / 64; maxByWords < shapeWorkers {
			shapeWorkers = max(1, maxByWords)
		}
	}
	topK := r.request.TopK
	desc := r.request.Order == QueryReadyOrderInt64Desc
	skipEmpty := r.request.SkipEmptyGroupKey
	emptyGlobal := r.groupDomain.emptyGlobal
	if shapeWorkers < 2 {
		considered := 0
		for wIdx, word := range r.seenBits {
			if word == 0 {
				continue
			}
			base := wIdx << 6
			for word != 0 {
				tz := bits.TrailingZeros64(word)
				word &= word - 1
				group := base + tz
				if skipEmpty && group == emptyGlobal {
					continue
				}
				minimum, maximum := r.int64Values[group], r.int64Max[group]
				if minimum < 0 && maximum > math.MaxInt64+minimum {
					return 0, fmt.Errorf("typedcolumn: query-ready int64 span overflow minimum=%d maximum=%d", minimum, maximum)
				}
				span := maximum - minimum
				considered++
				if len(r.resultGroups) == topK {
					worst := r.resultGroups[topK-1].Int64
					if (desc && span < worst) || (!desc && span > worst) {
						continue
					}
				}
				r.insertBoundedTopK(QueryReadyOperatorGroup{Key: r.groupDomain.valueAt(group), Int64: span})
			}
		}
		return considered, nil
	}
	workerTops := make([][]QueryReadyOperatorGroup, shapeWorkers)
	workerConsidered := make([]int, shapeWorkers)
	workerErrs := make([]error, shapeWorkers)
	var wg sync.WaitGroup
	wg.Add(shapeWorkers - 1)
	runChunk := func(w int) {
		if w != 0 {
			defer wg.Done()
		}
		wordStart := w * seenWords / shapeWorkers
		wordEnd := (w + 1) * seenWords / shapeWorkers
		seenBits := r.seenBits
		chunkSeen := 0
		for wIdx := wordStart; wIdx < wordEnd; wIdx++ {
			if word := seenBits[wIdx]; word != 0 {
				chunkSeen += bits.OnesCount64(word)
			}
		}
		if chunkSeen == 0 {
			return
		}
		localTop := make([]QueryReadyOperatorGroup, 0, min(topK, chunkSeen))
		considered := 0
		mins := r.int64Values
		maxs := r.int64Max
		for wIdx := wordStart; wIdx < wordEnd; wIdx++ {
			word := seenBits[wIdx]
			if word == 0 {
				continue
			}
			base := wIdx << 6
			for word != 0 {
				tz := bits.TrailingZeros64(word)
				word &= word - 1
				group := base + tz
				if skipEmpty && group == emptyGlobal {
					continue
				}
				minimum, maximum := mins[group], maxs[group]
				if minimum < 0 && maximum > math.MaxInt64+minimum {
					workerErrs[w] = fmt.Errorf("typedcolumn: query-ready int64 span overflow minimum=%d maximum=%d", minimum, maximum)
					return
				}
				span := maximum - minimum
				considered++
				if len(localTop) == topK {
					worst := localTop[topK-1].Int64
					if (desc && span < worst) || (!desc && span > worst) {
						continue
					}
				}
				localTop = r.insertBoundedTopKInto(localTop, QueryReadyOperatorGroup{Key: r.groupDomain.valueAt(group), Int64: span})
			}
		}
		workerTops[w] = localTop
		workerConsidered[w] = considered
	}
	for w := 1; w < shapeWorkers; w++ {
		go runChunk(w)
	}
	runChunk(0)
	wg.Wait()
	for _, err := range workerErrs {
		if err != nil {
			return 0, err
		}
	}
	totalConsidered := 0
	for w := 0; w < shapeWorkers; w++ {
		totalConsidered += workerConsidered[w]
		for _, candidate := range workerTops[w] {
			r.insertBoundedTopK(candidate)
		}
	}
	return totalConsidered, nil
}

func (r *QueryReadyOperator) insertBoundedTopKInto(dst []QueryReadyOperatorGroup, candidate QueryReadyOperatorGroup) []QueryReadyOperatorGroup {
	limit := r.request.TopK
	index, _ := slices.BinarySearchFunc(dst, candidate, func(existing, candidate QueryReadyOperatorGroup) int {
		return r.compareOrderedGroup(existing, candidate)
	})
	if index >= limit {
		return dst
	}
	if len(dst) < limit {
		dst = append(dst, QueryReadyOperatorGroup{})
	}
	copy(dst[index+1:], dst[index:len(dst)-1])
	dst[index] = candidate
	return dst
}

func (r *QueryReadyOperator) insertBoundedTopK(candidate QueryReadyOperatorGroup) {
	r.resultGroups = r.insertBoundedTopKInto(r.resultGroups, candidate)
}

func (r *QueryReadyOperator) orderAndLimit() {
	if r.request.TopK == 0 {
		slices.SortFunc(r.resultGroups, func(left, right QueryReadyOperatorGroup) int {
			if left.Key < right.Key {
				return -1
			}
			if left.Key > right.Key {
				return 1
			}
			if r.request.Kind == QueryReadyOperatorHourCount || r.request.Kind == QueryReadyOperatorGroupHourCount {
				return left.Hour - right.Hour
			}
			return 0
		})
		return
	}
	if r.usesBoundedTopKShape() {
		return
	}
	slices.SortFunc(r.resultGroups, r.compareOrderedGroup)
	if len(r.resultGroups) > r.request.TopK {
		r.resultGroups = r.resultGroups[:r.request.TopK]
	}
}

func (r *QueryReadyOperator) compareOrderedGroup(left, right QueryReadyOperatorGroup) int {
	switch r.request.Kind {
	case QueryReadyOperatorGroupCount, QueryReadyOperatorGroupCountDistinct, QueryReadyOperatorGroupCountAndDistinct:
		if left.Count != right.Count {
			if left.Count > right.Count {
				return -1
			}
			return 1
		}
	case QueryReadyOperatorHourCount, QueryReadyOperatorGroupHourCount:
		if left.Hour != right.Hour {
			return left.Hour - right.Hour
		}
	case QueryReadyOperatorGroupMinInt64, QueryReadyOperatorGroupMaxInt64, QueryReadyOperatorGroupSumInt64, QueryReadyOperatorGroupInt64Span:
		if left.Int64 != right.Int64 {
			if r.request.Order == QueryReadyOrderInt64Desc {
				if left.Int64 > right.Int64 {
					return -1
				}
				return 1
			}
			if left.Int64 < right.Int64 {
				return -1
			}
			return 1
		}
	}
	if left.Key < right.Key {
		return -1
	}
	if left.Key > right.Key {
		return 1
	}
	return 0
}

func (r *QueryReadyOperator) scratchBytes() int64 {
	bytes := int64(cap(r.counts)+cap(r.hourCounts)+cap(r.matchedRows))*8 + int64(cap(r.seenBits)+cap(r.int64Values)+cap(r.int64Max)+cap(r.distinctBits))*8
	bytes += int64(cap(r.fusedMin)+cap(r.fusedMax))*8 + int64(cap(r.fusedSeen))*4
	bytes += int64(cap(r.fusedWorkerValBuf)+cap(r.fusedWorkerMaxBuf)+cap(r.fusedWorkerSeenBuf)) * 8
	bytes += int64(cap(r.fusedWorkerErrors))*16 + int64(cap(r.fusedWorkerRows)+cap(r.fusedWorkerCodes))*8
	bytes += int64(cap(r.distinctWorkerCounts)+cap(r.distinctWorkerBits)) * 8
	bytes += int64(cap(r.distinctAtomicBits)+cap(r.distinctCounts)) * 8
	for _, domain := range r.domains {
		for _, translation := range domain.byPart {
			bytes += int64(cap(translation)) * 8
		}
	}
	for _, predicate := range r.predicates {
		bytes += int64(cap(predicate.allowed))
	}
	for _, part := range r.parts {
		for _, values := range part.values {
			bytes += int64(cap(values)) * 8
		}
		for projected := range part.nulls {
			bytes += int64(cap(part.nulls[projected]) + cap(part.defaults[projected]))
		}
		if part.scanner != nil {
			bytes += int64(cap(part.scanner.values)+cap(part.scanner.scratch))*8 + int64(cap(part.scanner.codes))*4
			bytes += int64(cap(part.scanner.bools) + cap(part.scanner.nulls) + cap(part.scanner.defaults))
		}
	}
	return bytes
}

func countBitRange(words []uint64, startBit, bitCount int) int {
	if bitCount <= 0 {
		return 0
	}
	endBit := startBit + bitCount
	firstWord := startBit / 64
	lastWord := (endBit - 1) / 64
	firstMask := ^uint64(0) << uint(startBit%64)
	lastShift := uint(endBit % 64)
	lastMask := ^uint64(0)
	if lastShift != 0 {
		lastMask = (uint64(1) << lastShift) - 1
	}
	if firstWord == lastWord {
		return bits.OnesCount64(words[firstWord] & firstMask & lastMask)
	}
	total := bits.OnesCount64(words[firstWord] & firstMask)
	for w := firstWord + 1; w < lastWord; w++ {
		total += bits.OnesCount64(words[w])
	}
	total += bits.OnesCount64(words[lastWord] & lastMask)
	return total
}

func countAtomicBitRange(words []atomic.Uint64, startBit, bitCount int) int {
	if bitCount <= 0 {
		return 0
	}
	endBit := startBit + bitCount
	firstWord := startBit / 64
	lastWord := (endBit - 1) / 64
	firstMask := ^uint64(0) << uint(startBit%64)
	lastShift := uint(endBit % 64)
	lastMask := ^uint64(0)
	if lastShift != 0 {
		lastMask = (uint64(1) << lastShift) - 1
	}
	if firstWord == lastWord {
		return bits.OnesCount64(words[firstWord].Load() & firstMask & lastMask)
	}
	total := bits.OnesCount64(words[firstWord].Load() & firstMask)
	for w := firstWord + 1; w < lastWord; w++ {
		total += bits.OnesCount64(words[w].Load())
	}
	total += bits.OnesCount64(words[lastWord].Load() & lastMask)
	return total
}

func (r *QueryReadyOperator) runDirectAnalyticParallel(stats QueryReadyExecutionStats) (queryReadyFusedParallelResult, bool) {
	if len(r.parts) < 2 {
		return queryReadyFusedParallelResult{}, false
	}
	workers := min(runtime.GOMAXPROCS(0), len(r.parts))
	if workers < 2 {
		return queryReadyFusedParallelResult{}, false
	}
	switch r.request.Kind {
	case QueryReadyOperatorGroupCount:
		if len(r.predicates) == 0 {
			return r.runDirectGroupCountParallel(stats, workers)
		}
		if len(r.predicates) == 1 {
			return r.runDirectGroupCountPred1Parallel(stats, workers)
		}
		return queryReadyFusedParallelResult{}, false
	case QueryReadyOperatorGroupSumInt64, QueryReadyOperatorGroupMinInt64, QueryReadyOperatorGroupMaxInt64:
		if len(r.predicates) > 1 {
			return queryReadyFusedParallelResult{}, false
		}
		return r.runDirectGroupInt64Parallel(stats, workers)
	case QueryReadyOperatorSumSecondOfDaySquare:
		if len(r.predicates) != 0 {
			return queryReadyFusedParallelResult{}, false
		}
		return r.runDirectSumSecondOfDaySquareParallel(stats, workers), true
	case QueryReadyOperatorGroupHourCount:
		return r.runDirectGroupHourCountParallel(stats, workers)
	case QueryReadyOperatorGroupCountDistinct, QueryReadyOperatorGroupCountAndDistinct:
		return r.runDirectGroupDistinctParallel(stats, workers)
	default:
		return queryReadyFusedParallelResult{}, false
	}
}

func (r *QueryReadyOperator) runDirectGroupCountParallel(stats QueryReadyExecutionStats, workers int) (queryReadyFusedParallelResult, bool) {
	groups := len(r.counts)
	const maxParallelGroupCountBytes = int64(64 << 20)
	if perWorkerBytes := int64(groups) * int64(unsafe.Sizeof(int(0))); perWorkerBytes > 0 {
		maxWorkers := int(maxParallelGroupCountBytes / perWorkerBytes)
		if workers > maxWorkers {
			workers = maxWorkers
		}
	}
	if workers < 2 {
		return queryReadyFusedParallelResult{}, false
	}
	started := time.Now()
	workerCounts := make([][]int, workers)
	workerErrs := make([]error, workers)
	workerCodes := make([]int, workers)
	var wg sync.WaitGroup
	wg.Add(workers - 1)
	runWorker := func(worker int) {
		if worker != 0 {
			defer wg.Done()
		}
		localCounts := make([]int, groups)
		translated := 0
		for partIndex := worker; partIndex < len(r.parts); partIndex += workers {
			part := &r.parts[partIndex]
			rows := part.part.Descriptor.RowCount
			groupColumn := part.direct[r.groupProjected]
			groupTranslation := r.groupDomain.byPart[partIndex]
			if len(groupColumn.absent) == 0 {
				tLen := len(groupTranslation)
				switch groupColumn.codeWidth {
				case 1:
					var c0, c1, c2, c3 [256]int
					values := groupColumn.values[:rows]
					i := 0
					for ; i+7 < rows; i += 8 {
						s := values[i : i+8 : i+8]
						c0[s[0]]++
						c1[s[1]]++
						c2[s[2]]++
						c3[s[3]]++
						c0[s[4]]++
						c1[s[5]]++
						c2[s[6]]++
						c3[s[7]]++
					}
					for ; i < rows; i++ {
						c0[values[i]]++
					}
					for code := 0; code < 256; code++ {
						cnt := c0[code] + c1[code] + c2[code] + c3[code]
						if cnt == 0 {
							continue
						}
						if code >= tLen || groupTranslation[code] < 0 {
							workerErrs[worker] = fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", code)
							return
						}
						localCounts[groupTranslation[code]] += cnt
					}
				case 2:
					b := groupColumn.values[:rows*2]
					for len(b) >= 2 {
						local := int(binary.LittleEndian.Uint16(b))
						b = b[2:]
						if local >= tLen || groupTranslation[local] < 0 {
							workerErrs[worker] = fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", local)
							return
						}
						localCounts[groupTranslation[local]]++
					}
				default:
					b := groupColumn.values[:rows*4]
					for len(b) >= 4 {
						local := binary.LittleEndian.Uint32(b)
						b = b[4:]
						if int(local) >= tLen || groupTranslation[local] < 0 {
							workerErrs[worker] = fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", local)
							return
						}
						localCounts[groupTranslation[local]]++
					}
				}
				translated += rows
			} else if groupColumn.codeWidth == 1 {
				tLen := len(groupTranslation)
				values := groupColumn.values[:rows]
				abs := groupColumn.absent
				var c0, c1, c2, c3 [256]int
				absentCount := 0
				row := 0
				for ; row+64 <= rows; row += 64 {
					byteIdx := row >> 3
					absWord := binary.LittleEndian.Uint64(abs[byteIdx:])
					if absWord == 0 {
						blk := values[row : row+64 : row+64]
						for j := 0; j < 64; j += 8 {
							c0[blk[j]]++
							c1[blk[j+1]]++
							c2[blk[j+2]]++
							c3[blk[j+3]]++
							c0[blk[j+4]]++
							c1[blk[j+5]]++
							c2[blk[j+6]]++
							c3[blk[j+7]]++
						}
						continue
					}
					if absWord == ^uint64(0) {
						absentCount += 64
						continue
					}
					for b := 0; b < 8; b++ {
						absByte := abs[byteIdx+b]
						base := row + b*8
						if absByte == 0 {
							s := values[base : base+8 : base+8]
							c0[s[0]]++
							c1[s[1]]++
							c2[s[2]]++
							c3[s[3]]++
							c0[s[4]]++
							c1[s[5]]++
							c2[s[6]]++
							c3[s[7]]++
						} else if absByte == 0xff {
							absentCount += 8
						} else {
							for bit := 0; bit < 8; bit++ {
								if absByte&(uint8(1)<<uint(bit)) == 0 {
									c0[values[base+bit]]++
								} else {
									absentCount++
								}
							}
						}
					}
				}
				for ; row+8 <= rows; row += 8 {
					absByte := abs[row>>3]
					if absByte == 0 {
						s := values[row : row+8 : row+8]
						c0[s[0]]++
						c1[s[1]]++
						c2[s[2]]++
						c3[s[3]]++
						c0[s[4]]++
						c1[s[5]]++
						c2[s[6]]++
						c3[s[7]]++
					} else if absByte == 0xff {
						absentCount += 8
					} else {
						for bit := 0; bit < 8; bit++ {
							if absByte&(uint8(1)<<uint(bit)) == 0 {
								c0[values[row+bit]]++
							} else {
								absentCount++
							}
						}
					}
				}
				for ; row < rows; row++ {
					if abs[row>>3]&(uint8(1)<<uint(row&7)) == 0 {
						c0[values[row]]++
					} else {
						absentCount++
					}
				}
				if absentCount > 0 {
					if r.groupDomain.emptyGlobal < 0 {
						workerErrs[worker] = errors.New("typedcolumn: query-ready direct nullable group has no empty domain")
						return
					}
					localCounts[r.groupDomain.emptyGlobal] += absentCount
				}
				for code := 0; code < 256; code++ {
					cnt := c0[code] + c1[code] + c2[code] + c3[code]
					if cnt == 0 {
						continue
					}
					if code >= tLen || groupTranslation[code] < 0 {
						workerErrs[worker] = fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", code)
						return
					}
					localCounts[groupTranslation[code]] += cnt
					translated += cnt
				}
			} else {
				abs := groupColumn.absent
				for row := 0; row < rows; row++ {
					group := r.groupDomain.emptyGlobal
					if abs[row>>3]&(uint8(1)<<uint(row&7)) == 0 {
						local := groupColumn.codeAtUnchecked(row)
						if int(local) >= len(groupTranslation) || groupTranslation[local] < 0 {
							workerErrs[worker] = fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", local)
							return
						}
						group = groupTranslation[local]
						translated++
					} else if group < 0 {
						workerErrs[worker] = errors.New("typedcolumn: query-ready direct nullable group has no empty domain")
						return
					}
					localCounts[group]++
				}
			}
		}
		workerCounts[worker] = localCounts
		workerCodes[worker] = translated
	}
	for w := 1; w < workers; w++ {
		go runWorker(w)
	}
	runWorker(0)
	wg.Wait()
	elapsed := time.Since(started).Nanoseconds()
	for w := range workerErrs {
		if workerErrs[w] != nil {
			return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: workerErrs[w]}, true
		}
		for g, c := range workerCounts[w] {
			r.counts[g] += c
		}
		stats.CodeTranslations += workerCodes[w]
	}
	for i := range r.parts {
		part := &r.parts[i]
		rows := part.part.Descriptor.RowCount
		stats.RowsScanned += rows
		stats.RowsMatched += rows
		if part.role == PartRoleBase {
			stats.BaseRowsScanned += rows
		} else {
			stats.DeltaRowsScanned += rows
		}
		for _, col := range part.direct {
			stats.DecodedBytes += int64(len(col.values) + len(col.absent))
		}
	}
	stats.ReductionNanos += elapsed
	stats.BaseScanNanos += elapsed
	shapeStart := time.Now()
	if err := r.shapeGroups(0, &stats); err != nil {
		stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
		return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: err}, true
	}
	stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
	orderStart := time.Now()
	r.orderAndLimit()
	stats.OrderingTopKNanos = time.Since(orderStart).Nanoseconds()
	stats.GroupsReturned = len(r.resultGroups)
	stats.ScratchBytes = r.scratchBytes()
	return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Groups: r.resultGroups, Stats: stats}}, true
}

func (r *QueryReadyOperator) runDirectSumSecondOfDaySquareParallel(stats QueryReadyExecutionStats, workers int) queryReadyFusedParallelResult {
	started := time.Now()
	workerSums := make([]int64, workers)
	var wg sync.WaitGroup
	wg.Add(workers - 1)
	runWorker := func(worker int) {
		if worker != 0 {
			defer wg.Done()
		}
		var sum int64
		for partIndex := worker; partIndex < len(r.parts); partIndex += workers {
			part := &r.parts[partIndex]
			rows := part.part.Descriptor.RowCount
			valueColumn := part.direct[r.valueProjected]
			sum += sumSecondOfDaySquareDirect(valueColumn.values, rows)
		}
		workerSums[worker] = sum
	}
	for w := 1; w < workers; w++ {
		go runWorker(w)
	}
	runWorker(0)
	wg.Wait()
	elapsed := time.Since(started).Nanoseconds()
	var totalSum int64
	for _, s := range workerSums {
		totalSum += s
	}
	for i := range r.parts {
		part := &r.parts[i]
		rows := part.part.Descriptor.RowCount
		stats.RowsScanned += rows
		stats.RowsMatched += rows
		if part.role == PartRoleBase {
			stats.BaseRowsScanned += rows
		} else {
			stats.DeltaRowsScanned += rows
		}
		for _, col := range part.direct {
			stats.DecodedBytes += int64(len(col.values) + len(col.absent))
		}
	}
	stats.ReductionNanos += elapsed
	stats.BaseScanNanos += elapsed
	shapeStart := time.Now()
	if err := r.shapeGroups(totalSum, &stats); err != nil {
		stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
		return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: err}
	}
	stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
	orderStart := time.Now()
	r.orderAndLimit()
	stats.OrderingTopKNanos = time.Since(orderStart).Nanoseconds()
	stats.GroupsReturned = len(r.resultGroups)
	stats.ScratchBytes = r.scratchBytes()
	return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Groups: r.resultGroups, Stats: stats}}
}

func sumSecondOfDaySquareDirect(vals []byte, rows int) int64 {
	return colsimd.SumSecondOfDaySquareLE(vals[:rows*8])
}

func (r *QueryReadyOperator) runDirectGroupHourCountParallel(stats QueryReadyExecutionStats, workers int) (queryReadyFusedParallelResult, bool) {
	numPreds := len(r.predicates)
	if numPreds == 0 || numPreds > 3 {
		return queryReadyFusedParallelResult{}, false
	}
	for partIndex := range r.parts {
		part := &r.parts[partIndex]
		rows := part.part.Descriptor.RowCount
		if len(part.predicates) != numPreds || partIndex >= len(r.groupDomain.byPart) {
			return queryReadyFusedParallelResult{}, false
		}
		for pi := range part.predicates {
			if part.predicates[pi].allowed8 == nil || len(part.predicates[pi].column.values) < rows {
				return queryReadyFusedParallelResult{}, false
			}
		}
		groupCol := part.direct[r.groupProjected]
		valCol := part.direct[r.valueProjected]
		if groupCol.kind != QueryReadyExecutionColumnCode || valCol.kind != QueryReadyExecutionColumnInt64 ||
			len(groupCol.values) < rows*groupCol.codeWidth || len(valCol.values) < rows*8 {
			return queryReadyFusedParallelResult{}, false
		}
	}
	hourLen := len(r.hourCounts)
	const maxParallelHourHistBytes = int64(64 << 20)
	if perWorkerBytes := int64(hourLen) * int64(unsafe.Sizeof(int(0))); perWorkerBytes > 0 {
		maxWorkers := int(maxParallelHourHistBytes / perWorkerBytes)
		if workers > maxWorkers {
			workers = maxWorkers
		}
	}
	if workers < 2 {
		return queryReadyFusedParallelResult{}, false
	}
	started := time.Now()
	workerHours := make([][]int, workers)
	workerErrs := make([]error, workers)
	workerRows := make([]int, workers)
	workerCodes := make([]int, workers)
	var wg sync.WaitGroup
	wg.Add(workers - 1)
	runWorker := func(worker int) {
		if worker != 0 {
			defer wg.Done()
		}
		localHours := make([]int, hourLen)
		var matchBuf [queryReadyDirectMatchBatchSize]int
		var groupsBuf [queryReadyDirectMatchBatchSize]int
		emptyGlobal := r.groupDomain.emptyGlobal
		matched, translated := 0, 0
		for partIndex := worker; partIndex < len(r.parts); partIndex += workers {
			part := &r.parts[partIndex]
			rows := part.part.Descriptor.RowCount
			groupColumn := part.direct[r.groupProjected]
			valueColumn := part.direct[r.valueProjected]
			valBytes := valueColumn.values[:rows*8]
			groupTranslation := r.groupDomain.byPart[partIndex]
			var p0, p1, p2 *queryReadyDirectPredicatePart
			p0 = &part.predicates[0]
			if numPreds >= 2 {
				p1 = &part.predicates[1]
			}
			if numPreds == 3 {
				p2 = &part.predicates[2]
			}
			for cursor := 0; cursor < rows; {
				var n int
				switch numPreds {
				case 1:
					cursor, n = nextMatchedDirectBatch1(cursor, rows, p0, matchBuf[:])
				case 2:
					cursor, n = nextMatchedDirectBatch2(cursor, rows, p0, p1, matchBuf[:])
				default:
					cursor, n = nextMatchedDirectBatch3(cursor, rows, p0, p1, p2, matchBuf[:])
				}
				if n == 0 {
					break
				}
				batch := matchBuf[:n]
				tr, err := translateDirectBatch(batch, rows, groupColumn, groupTranslation, emptyGlobal, groupsBuf[:n], "typedcolumn: query-ready direct group")
				if err != nil {
					workerErrs[worker] = err
					return
				}
				for i, row := range batch {
					micros := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					var hour int
					if micros >= 0 {
						hour = int((uint64(micros) / 3_600_000_000) % 24)
					} else {
						secondOfDay := floorUnixSeconds(micros) % 86_400
						if secondOfDay < 0 {
							secondOfDay += 86_400
						}
						hour = int(secondOfDay / 3_600)
					}
					localHours[groupsBuf[i]*24+hour]++
				}
				matched += n
				translated += tr
			}
		}
		workerHours[worker] = localHours
		workerRows[worker] = matched
		workerCodes[worker] = translated
	}
	for w := 1; w < workers; w++ {
		go runWorker(w)
	}
	runWorker(0)
	wg.Wait()
	elapsed := time.Since(started).Nanoseconds()
	for w := range workerErrs {
		if workerErrs[w] != nil {
			return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: workerErrs[w]}, true
		}
		for idx, c := range workerHours[w] {
			r.hourCounts[idx] += c
		}
		stats.RowsMatched += workerRows[w]
		stats.CodeTranslations += workerCodes[w]
	}
	for i := range r.parts {
		part := &r.parts[i]
		rows := part.part.Descriptor.RowCount
		stats.RowsScanned += rows
		if part.role == PartRoleBase {
			stats.BaseRowsScanned += rows
		} else {
			stats.DeltaRowsScanned += rows
		}
		for _, col := range part.direct {
			stats.DecodedBytes += int64(len(col.values) + len(col.absent))
		}
	}
	stats.FusedPredicateReductionExecutions = 1
	stats.FusedPredicateReductionWorkers = workers
	stats.FusedPredicateReductionNanos = elapsed
	stats.ReductionNanos += elapsed
	stats.BaseScanNanos += elapsed
	shapeStart := time.Now()
	if err := r.shapeGroups(0, &stats); err != nil {
		stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
		return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: err}, true
	}
	stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
	orderStart := time.Now()
	r.orderAndLimit()
	stats.OrderingTopKNanos = time.Since(orderStart).Nanoseconds()
	stats.GroupsReturned = len(r.resultGroups)
	stats.ScratchBytes = r.scratchBytes()
	return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Groups: r.resultGroups, Stats: stats}}, true
}

func (r *QueryReadyOperator) runDirectGroupDistinctParallel(stats QueryReadyExecutionStats, workers int) (queryReadyFusedParallelResult, bool) {
	numPreds := len(r.predicates)
	if numPreds > 3 {
		return queryReadyFusedParallelResult{}, false
	}
	bitWords := r.distinctBitWords
	useSharedAtomic := bitWords > 0 && workers >= 2 && int64(workers-1)*int64(bitWords)*8 > queryReadyMaxDistinctParallelWorkerBytes
	for partIndex := range r.parts {
		part := &r.parts[partIndex]
		rows := part.part.Descriptor.RowCount
		if len(part.predicates) != numPreds || partIndex >= len(r.groupDomain.byPart) || partIndex >= len(r.distinctDomain.byPart) {
			return queryReadyFusedParallelResult{}, false
		}
		for pi := range part.predicates {
			if part.predicates[pi].allowed8 == nil || len(part.predicates[pi].column.values) < rows {
				return queryReadyFusedParallelResult{}, false
			}
		}
		groupCol := part.direct[r.groupProjected]
		distinctCol := part.direct[r.distinctProjected]
		if groupCol.kind != QueryReadyExecutionColumnCode || distinctCol.kind != QueryReadyExecutionColumnCode ||
			len(groupCol.values) < rows*groupCol.codeWidth || len(distinctCol.values) < rows*distinctCol.codeWidth {
			return queryReadyFusedParallelResult{}, false
		}
	}
	started := time.Now()
	groups := len(r.counts)
	distinctCard := r.distinctDomain.len()
	extraCounts := (workers - 1) * groups
	if cap(r.distinctWorkerCounts) < extraCounts {
		r.distinctWorkerCounts = make([]int, extraCounts)
	} else {
		r.distinctWorkerCounts = r.distinctWorkerCounts[:extraCounts]
	}
	var atomicBits []atomic.Uint64
	if useSharedAtomic {
		needsClear := true
		if cap(r.distinctAtomicBits) < bitWords {
			r.distinctAtomicBits = make([]atomic.Uint64, bitWords)
			needsClear = false
		} else {
			r.distinctAtomicBits = r.distinctAtomicBits[:bitWords]
		}
		atomicBits = r.distinctAtomicBits
		if needsClear {
			if bitWords >= 8192 {
				var clearWG sync.WaitGroup
				clearWG.Add(workers - 1)
				clearChunk := func(w int) {
					if w != 0 {
						defer clearWG.Done()
					}
					wStart := w * bitWords / workers
					wEnd := (w + 1) * bitWords / workers
					clear(atomicBits[wStart:wEnd])
				}
				for w := 1; w < workers; w++ {
					go clearChunk(w)
				}
				clearChunk(0)
				clearWG.Wait()
			} else {
				clear(atomicBits)
			}
		}
	} else {
		r.ensureDistinctBits()
		extraBits := (workers - 1) * bitWords
		if cap(r.distinctWorkerBits) < extraBits {
			r.distinctWorkerBits = make([]uint64, extraBits)
		} else {
			r.distinctWorkerBits = r.distinctWorkerBits[:extraBits]
		}
	}
	workerErrs := make([]error, workers)
	workerRows := make([]int, workers)
	workerCodes := make([]int, workers)
	var wg sync.WaitGroup
	wg.Add(workers - 1)
	runWorker := func(worker int) {
		if worker != 0 {
			defer wg.Done()
		}
		var localCounts []int
		var localBits []uint64
		if worker == 0 {
			localCounts = r.counts
			if !useSharedAtomic {
				localBits = r.distinctBits
			}
		} else {
			cOff := (worker - 1) * groups
			localCounts = r.distinctWorkerCounts[cOff : cOff+groups]
			clear(localCounts)
			if !useSharedAtomic {
				bOff := (worker - 1) * bitWords
				localBits = r.distinctWorkerBits[bOff : bOff+bitWords]
				clear(localBits)
			}
		}
		var matchBuf [queryReadyDirectMatchBatchSize]int
		var groupsBuf [queryReadyDirectMatchBatchSize]int
		var distinctsBuf [queryReadyDirectMatchBatchSize]int
		var groupMap [256]int
		var groupBase [256]int
		groupEmptyGlobal := r.groupDomain.emptyGlobal
		distinctEmptyGlobal := r.distinctDomain.emptyGlobal
		matched, translated := 0, 0
		for partIndex := worker; partIndex < len(r.parts); partIndex += workers {
			part := &r.parts[partIndex]
			rows := part.part.Descriptor.RowCount
			groupColumn := part.direct[r.groupProjected]
			distinctColumn := part.direct[r.distinctProjected]
			groupTranslation := r.groupDomain.byPart[partIndex]
			distinctTranslation := r.distinctDomain.byPart[partIndex]
			fastCode1 := groupColumn.codeWidth == 1 && len(groupColumn.absent) == 0 && len(distinctColumn.absent) == 0
			if fastCode1 {
				for i := range groupMap {
					groupMap[i] = -1
				}
				for i, g := range groupTranslation {
					if i >= len(groupMap) {
						break
					}
					groupMap[i] = g
					if g >= 0 {
						groupBase[i] = g * distinctCard
					}
				}
			}
			if numPreds == 0 {
				if fastCode1 {
					var tr int
					var err error
					if useSharedAtomic {
						tr, err = reduceGroupDistinctAllCode1Atomic(rows, groupColumn.values, distinctColumn, &groupMap, &groupBase, distinctTranslation, localCounts, atomicBits)
					} else {
						tr, err = reduceGroupDistinctAllCode1(rows, groupColumn.values, distinctColumn, &groupMap, &groupBase, distinctTranslation, localCounts, localBits)
					}
					if err != nil {
						workerErrs[worker] = err
						return
					}
					matched += rows
					translated += tr
					continue
				}
				for start := 0; start < rows; start += queryReadyDirectMatchBatchSize {
					end := min(start+queryReadyDirectMatchBatchSize, rows)
					n := end - start
					for i := 0; i < n; i++ {
						matchBuf[i] = start + i
					}
					batch := matchBuf[:n]
					trG, err := translateDirectBatch(batch, rows, groupColumn, groupTranslation, groupEmptyGlobal, groupsBuf[:n], "typedcolumn: query-ready direct group")
					if err != nil {
						workerErrs[worker] = err
						return
					}
					trD, err := translateDirectBatch(batch, rows, distinctColumn, distinctTranslation, distinctEmptyGlobal, distinctsBuf[:n], "typedcolumn: query-ready direct distinct")
					if err != nil {
						workerErrs[worker] = err
						return
					}
					if useSharedAtomic {
						for i := 0; i < n; i++ {
							g := groupsBuf[i]
							localCounts[g]++
							bitIdx := uint(g*distinctCard + distinctsBuf[i])
							wordIdx := bitIdx >> 6
							mask := uint64(1) << (bitIdx & 63)
							if (atomicBits[wordIdx].Load() & mask) == 0 {
								atomicBits[wordIdx].Or(mask)
							}
						}
					} else {
						for i := 0; i < n; i++ {
							g := groupsBuf[i]
							localCounts[g]++
							cell := uint(g*distinctCard + distinctsBuf[i])
							localBits[cell>>6] |= uint64(1) << (cell & 63)
						}
					}
					matched += n
					translated += trG + trD
				}
				continue
			}
			var p0, p1, p2 *queryReadyDirectPredicatePart
			p0 = &part.predicates[0]
			if numPreds >= 2 {
				p1 = &part.predicates[1]
			}
			if numPreds == 3 {
				p2 = &part.predicates[2]
			}
			if numPreds == 2 && fastCode1 && !p0.emptyAllowed && !p1.emptyAllowed && len(p0.column.absent) == 0 && len(p1.column.absent) == 0 {
				var m, tr int
				var err error
				if useSharedAtomic {
					m, tr, err = reduceGroupDistinctPred2Code1Atomic(rows, p0, p1, groupColumn.values, distinctColumn, &groupMap, &groupBase, distinctTranslation, localCounts, atomicBits)
				} else {
					m, tr, err = reduceGroupDistinctPred2Code1(rows, p0, p1, groupColumn.values, distinctColumn, &groupMap, &groupBase, distinctTranslation, localCounts, localBits)
				}
				if err != nil {
					workerErrs[worker] = err
					return
				}
				matched += m
				translated += tr
				continue
			}
			for cursor := 0; cursor < rows; {
				var n int
				switch numPreds {
				case 1:
					cursor, n = nextMatchedDirectBatch1(cursor, rows, p0, matchBuf[:])
				case 2:
					cursor, n = nextMatchedDirectBatch2(cursor, rows, p0, p1, matchBuf[:])
				default:
					cursor, n = nextMatchedDirectBatch3(cursor, rows, p0, p1, p2, matchBuf[:])
				}
				if n == 0 {
					break
				}
				batch := matchBuf[:n]
				if fastCode1 {
					var tr int
					var err error
					if useSharedAtomic {
						tr, err = reduceGroupDistinctBatchCode1Atomic(batch, rows, groupColumn.values, distinctColumn, &groupMap, &groupBase, distinctTranslation, localCounts, atomicBits)
					} else {
						tr, err = reduceGroupDistinctBatchCode1(batch, rows, groupColumn.values, distinctColumn, &groupMap, &groupBase, distinctTranslation, localCounts, localBits)
					}
					if err != nil {
						workerErrs[worker] = err
						return
					}
					matched += n
					translated += tr
					continue
				}
				trG, err := translateDirectBatch(batch, rows, groupColumn, groupTranslation, groupEmptyGlobal, groupsBuf[:n], "typedcolumn: query-ready direct group")
				if err != nil {
					workerErrs[worker] = err
					return
				}
				trD, err := translateDirectBatch(batch, rows, distinctColumn, distinctTranslation, distinctEmptyGlobal, distinctsBuf[:n], "typedcolumn: query-ready direct distinct")
				if err != nil {
					workerErrs[worker] = err
					return
				}
				if useSharedAtomic {
					for i := 0; i < n; i++ {
						g := groupsBuf[i]
						localCounts[g]++
						bitIdx := uint(g*distinctCard + distinctsBuf[i])
						wordIdx := bitIdx >> 6
						mask := uint64(1) << (bitIdx & 63)
						if (atomicBits[wordIdx].Load() & mask) == 0 {
							atomicBits[wordIdx].Or(mask)
						}
					}
				} else {
					for i := 0; i < n; i++ {
						g := groupsBuf[i]
						localCounts[g]++
						cell := uint(g*distinctCard + distinctsBuf[i])
						localBits[cell>>6] |= uint64(1) << (cell & 63)
					}
				}
				matched += n
				translated += trG + trD
			}
		}
		workerRows[worker] = matched
		workerCodes[worker] = translated
	}
	for w := 1; w < workers; w++ {
		go runWorker(w)
	}
	runWorker(0)
	wg.Wait()
	elapsed := time.Since(started).Nanoseconds()
	for w := range workerErrs {
		if workerErrs[w] != nil {
			return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: workerErrs[w]}, true
		}
		stats.RowsMatched += workerRows[w]
		stats.CodeTranslations += workerCodes[w]
	}
	for w := 1; w < workers; w++ {
		wc := r.distinctWorkerCounts[(w-1)*groups : w*groups]
		for g, c := range wc {
			r.counts[g] += c
		}
	}
	if useSharedAtomic {
		if cap(r.distinctCounts) < groups {
			r.distinctCounts = make([]int, groups)
		} else {
			r.distinctCounts = r.distinctCounts[:groups]
		}
		r.computeDistinctCountsAtomic(atomicBits, distinctCard, bitWords, workers)
		r.useDistinctCounts = true
	} else if bitWords > 0 && workers >= 2 {
		mergeWorkers := 1
		if bitWords >= 4096 {
			mergeWorkers = runtime.GOMAXPROCS(0)
			if maxByWords := bitWords / 512; maxByWords < mergeWorkers {
				mergeWorkers = max(1, maxByWords)
			}
		}
		if mergeWorkers >= 2 {
			var mergeWG sync.WaitGroup
			mergeWG.Add(mergeWorkers - 1)
			mergeChunk := func(mw int) {
				if mw != 0 {
					defer mergeWG.Done()
				}
				wStart := mw * bitWords / mergeWorkers
				wEnd := (mw + 1) * bitWords / mergeWorkers
				dst := r.distinctBits[wStart:wEnd]
				for w := 1; w < workers; w++ {
					src := r.distinctWorkerBits[(w-1)*bitWords+wStart : (w-1)*bitWords+wEnd]
					for i, v := range src {
						dst[i] |= v
					}
				}
			}
			for mw := 1; mw < mergeWorkers; mw++ {
				go mergeChunk(mw)
			}
			mergeChunk(0)
			mergeWG.Wait()
		} else {
			for w := 1; w < workers; w++ {
				lb := r.distinctWorkerBits[(w-1)*bitWords : w*bitWords]
				for i, v := range lb {
					r.distinctBits[i] |= v
				}
			}
		}
	}
	for i := range r.parts {
		part := &r.parts[i]
		rows := part.part.Descriptor.RowCount
		stats.RowsScanned += rows
		if part.role == PartRoleBase {
			stats.BaseRowsScanned += rows
		} else {
			stats.DeltaRowsScanned += rows
		}
		for _, col := range part.direct {
			stats.DecodedBytes += int64(len(col.values) + len(col.absent))
		}
	}
	stats.FusedPredicateReductionExecutions = 1
	stats.FusedPredicateReductionWorkers = workers
	stats.FusedPredicateReductionNanos = elapsed
	stats.ReductionNanos += elapsed
	stats.BaseScanNanos += elapsed
	shapeStart := time.Now()
	if err := r.shapeGroups(0, &stats); err != nil {
		stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
		return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: err}, true
	}
	stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
	orderStart := time.Now()
	r.orderAndLimit()
	stats.OrderingTopKNanos = time.Since(orderStart).Nanoseconds()
	stats.GroupsReturned = len(r.resultGroups)
	stats.ScratchBytes = r.scratchBytes()
	return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Groups: r.resultGroups, Stats: stats}}, true
}

func reduceGroupDistinctPred2Code1(
	rows int,
	p0, p1 *queryReadyDirectPredicatePart,
	gVals []byte,
	distinctColumn QueryReadyExecutionColumnView,
	groupMap, groupBase *[256]int,
	distinctTranslation []int,
	localCounts []int,
	localBits []uint64,
) (int, int, error) {
	v0, v1 := p0.column.values[:rows], p1.column.values[:rows]
	if p0.singleCode && p1.singleCode {
		var batch [256]int
		matched := 0
		for cursor := 0; cursor < rows; {
			next, n := colsimd.FilterEq2Uint8Indices(v0, v1, p0.targetCode, p1.targetCode, cursor, rows, batch[:])
			cursor = next
			if n == 0 {
				continue
			}
			if _, err := reduceGroupDistinctBatchCode1(batch[:n], rows, gVals, distinctColumn, groupMap, groupBase, distinctTranslation, localCounts, localBits); err != nil {
				return 0, 0, err
			}
			matched += n
		}
		return matched, matched * 2, nil
	}
	a0, a1 := p0.allowed8, p1.allowed8
	gVals = gVals[:rows]
	dLen := len(distinctTranslation)
	matched := 0
	switch distinctColumn.codeWidth {
	case 1:
		dVals := distinctColumn.values[:rows]
		for row := 0; row < rows; row++ {
			if !a0[v0[row]] || !a1[v1[row]] {
				continue
			}
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(dVals[row])
			if dLocal >= dLen {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			cell := uint(groupBase[gc] + d)
			localBits[cell>>6] |= uint64(1) << (cell & 63)
			matched++
		}
	case 2:
		dVals := distinctColumn.values[:rows*2]
		for row := 0; row < rows; row++ {
			if !a0[v0[row]] || !a1[v1[row]] {
				continue
			}
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(binary.LittleEndian.Uint16(dVals[row*2:]))
			if dLocal >= dLen {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			cell := uint(groupBase[gc] + d)
			localBits[cell>>6] |= uint64(1) << (cell & 63)
			matched++
		}
	default:
		dVals := distinctColumn.values[:rows*4]
		for row := 0; row < rows; row++ {
			if !a0[v0[row]] || !a1[v1[row]] {
				continue
			}
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := binary.LittleEndian.Uint32(dVals[row*4:])
			if int(dLocal) >= dLen {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			cell := uint(groupBase[gc] + d)
			localBits[cell>>6] |= uint64(1) << (cell & 63)
			matched++
		}
	}
	return matched, matched * 2, nil
}

func reduceGroupDistinctBatchCode1(
	batch []int,
	rows int,
	gVals []byte,
	distinctColumn QueryReadyExecutionColumnView,
	groupMap, groupBase *[256]int,
	distinctTranslation []int,
	localCounts []int,
	localBits []uint64,
) (int, error) {
	gVals = gVals[:rows]
	dLen := len(distinctTranslation)
	switch distinctColumn.codeWidth {
	case 1:
		dVals := distinctColumn.values[:rows]
		for _, row := range batch {
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(dVals[row])
			if dLocal >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			cell := uint(groupBase[gc] + d)
			localBits[cell>>6] |= uint64(1) << (cell & 63)
		}
	case 2:
		dVals := distinctColumn.values[:rows*2]
		for _, row := range batch {
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(binary.LittleEndian.Uint16(dVals[row*2:]))
			if dLocal >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			cell := uint(groupBase[gc] + d)
			localBits[cell>>6] |= uint64(1) << (cell & 63)
		}
	default:
		dVals := distinctColumn.values[:rows*4]
		for _, row := range batch {
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := binary.LittleEndian.Uint32(dVals[row*4:])
			if int(dLocal) >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			cell := uint(groupBase[gc] + d)
			localBits[cell>>6] |= uint64(1) << (cell & 63)
		}
	}
	return len(batch) * 2, nil
}

func reduceGroupDistinctAllCode1(
	rows int,
	gVals []byte,
	distinctColumn QueryReadyExecutionColumnView,
	groupMap, groupBase *[256]int,
	distinctTranslation []int,
	localCounts []int,
	localBits []uint64,
) (int, error) {
	gVals = gVals[:rows]
	dLen := len(distinctTranslation)
	switch distinctColumn.codeWidth {
	case 1:
		dVals := distinctColumn.values[:rows]
		for row, gc := range gVals {
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(dVals[row])
			if dLocal >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			cell := uint(groupBase[gc] + d)
			localBits[cell>>6] |= uint64(1) << (cell & 63)
		}
	case 2:
		dVals := distinctColumn.values[:rows*2]
		for row, gc := range gVals {
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(binary.LittleEndian.Uint16(dVals[row*2:]))
			if dLocal >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			cell := uint(groupBase[gc] + d)
			localBits[cell>>6] |= uint64(1) << (cell & 63)
		}
	default:
		dVals := distinctColumn.values[:rows*4]
		for row, gc := range gVals {
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := binary.LittleEndian.Uint32(dVals[row*4:])
			if int(dLocal) >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			cell := uint(groupBase[gc] + d)
			localBits[cell>>6] |= uint64(1) << (cell & 63)
		}
	}
	return rows * 2, nil
}

func (r *QueryReadyOperator) computeDistinctCountsAtomic(atomicBits []atomic.Uint64, distinctCard, bitWords, workers int) {
	groups := len(r.counts)
	if groups == 0 || distinctCard == 0 {
		clear(r.distinctCounts)
		return
	}
	if bitWords < 8192 || workers < 2 {
		for g, c := range r.counts {
			if c == 0 {
				r.distinctCounts[g] = 0
				continue
			}
			r.distinctCounts[g] = countAtomicBitRange(atomicBits, g*distinctCard, distinctCard)
		}
		return
	}
	activeGroups := make([]int, 0, groups)
	for g, c := range r.counts {
		if c == 0 {
			r.distinctCounts[g] = 0
		} else {
			activeGroups = append(activeGroups, g)
		}
	}
	if len(activeGroups) == 0 {
		return
	}
	if len(activeGroups) >= workers {
		var countWG sync.WaitGroup
		countWG.Add(workers - 1)
		runChunk := func(w int) {
			if w != 0 {
				defer countWG.Done()
			}
			gStart := w * len(activeGroups) / workers
			gEnd := (w + 1) * len(activeGroups) / workers
			for _, g := range activeGroups[gStart:gEnd] {
				r.distinctCounts[g] = countAtomicBitRange(atomicBits, g*distinctCard, distinctCard)
			}
		}
		for w := 1; w < workers; w++ {
			go runChunk(w)
		}
		runChunk(0)
		countWG.Wait()
		return
	}
	partials := make([]int, workers)
	for _, g := range activeGroups {
		startBit := g * distinctCard
		endBit := startBit + distinctCard
		firstWord := startBit / 64
		lastWord := (endBit - 1) / 64
		if lastWord-firstWord < 2048 {
			r.distinctCounts[g] = countAtomicBitRange(atomicBits, startBit, distinctCard)
			continue
		}
		firstMask := ^uint64(0) << uint(startBit%64)
		lastShift := uint(endBit % 64)
		lastMask := ^uint64(0)
		if lastShift != 0 {
			lastMask = (uint64(1) << lastShift) - 1
		}
		interiorStart := firstWord + 1
		interiorWords := lastWord - interiorStart
		var countWG sync.WaitGroup
		countWG.Add(workers - 1)
		runChunk := func(w int) {
			if w != 0 {
				defer countWG.Done()
			}
			wStart := interiorStart + w*interiorWords/workers
			wEnd := interiorStart + (w+1)*interiorWords/workers
			sum := 0
			for idx := wStart; idx < wEnd; idx++ {
				sum += bits.OnesCount64(atomicBits[idx].Load())
			}
			partials[w] = sum
		}
		for w := 1; w < workers; w++ {
			go runChunk(w)
		}
		runChunk(0)
		countWG.Wait()
		total := bits.OnesCount64(atomicBits[firstWord].Load()&firstMask) + bits.OnesCount64(atomicBits[lastWord].Load()&lastMask)
		for _, p := range partials {
			total += p
		}
		r.distinctCounts[g] = total
	}
}

func reduceGroupDistinctPred2Code1Atomic(
	rows int,
	p0, p1 *queryReadyDirectPredicatePart,
	gVals []byte,
	distinctColumn QueryReadyExecutionColumnView,
	groupMap, groupBase *[256]int,
	distinctTranslation []int,
	localCounts []int,
	atomicBits []atomic.Uint64,
) (int, int, error) {
	v0, v1 := p0.column.values[:rows], p1.column.values[:rows]
	if p0.singleCode && p1.singleCode {
		var batch [256]int
		matched := 0
		for cursor := 0; cursor < rows; {
			next, n := colsimd.FilterEq2Uint8Indices(v0, v1, p0.targetCode, p1.targetCode, cursor, rows, batch[:])
			cursor = next
			if n == 0 {
				continue
			}
			if _, err := reduceGroupDistinctBatchCode1Atomic(batch[:n], rows, gVals, distinctColumn, groupMap, groupBase, distinctTranslation, localCounts, atomicBits); err != nil {
				return 0, 0, err
			}
			matched += n
		}
		return matched, matched * 2, nil
	}
	a0, a1 := p0.allowed8, p1.allowed8
	gVals = gVals[:rows]
	dLen := len(distinctTranslation)
	matched := 0
	switch distinctColumn.codeWidth {
	case 1:
		dVals := distinctColumn.values[:rows]
		for row := 0; row < rows; row++ {
			if !a0[v0[row]] || !a1[v1[row]] {
				continue
			}
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(dVals[row])
			if dLocal >= dLen {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			bitIdx := uint(groupBase[gc] + d)
			wordIdx := bitIdx >> 6
			mask := uint64(1) << (bitIdx & 63)
			if (atomicBits[wordIdx].Load() & mask) == 0 {
				atomicBits[wordIdx].Or(mask)
			}
			matched++
		}
	case 2:
		dVals := distinctColumn.values[:rows*2]
		for row := 0; row < rows; row++ {
			if !a0[v0[row]] || !a1[v1[row]] {
				continue
			}
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(binary.LittleEndian.Uint16(dVals[row*2:]))
			if dLocal >= dLen {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			bitIdx := uint(groupBase[gc] + d)
			wordIdx := bitIdx >> 6
			mask := uint64(1) << (bitIdx & 63)
			if (atomicBits[wordIdx].Load() & mask) == 0 {
				atomicBits[wordIdx].Or(mask)
			}
			matched++
		}
	default:
		dVals := distinctColumn.values[:rows*4]
		for row := 0; row < rows; row++ {
			if !a0[v0[row]] || !a1[v1[row]] {
				continue
			}
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := binary.LittleEndian.Uint32(dVals[row*4:])
			if int(dLocal) >= dLen {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			bitIdx := uint(groupBase[gc] + d)
			wordIdx := bitIdx >> 6
			mask := uint64(1) << (bitIdx & 63)
			if (atomicBits[wordIdx].Load() & mask) == 0 {
				atomicBits[wordIdx].Or(mask)
			}
			matched++
		}
	}
	return matched, matched * 2, nil
}

func reduceGroupDistinctBatchCode1Atomic(
	batch []int,
	rows int,
	gVals []byte,
	distinctColumn QueryReadyExecutionColumnView,
	groupMap, groupBase *[256]int,
	distinctTranslation []int,
	localCounts []int,
	atomicBits []atomic.Uint64,
) (int, error) {
	gVals = gVals[:rows]
	dLen := len(distinctTranslation)
	switch distinctColumn.codeWidth {
	case 1:
		dVals := distinctColumn.values[:rows]
		for _, row := range batch {
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(dVals[row])
			if dLocal >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			bitIdx := uint(groupBase[gc] + d)
			wordIdx := bitIdx >> 6
			mask := uint64(1) << (bitIdx & 63)
			if (atomicBits[wordIdx].Load() & mask) == 0 {
				atomicBits[wordIdx].Or(mask)
			}
		}
	case 2:
		dVals := distinctColumn.values[:rows*2]
		for _, row := range batch {
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(binary.LittleEndian.Uint16(dVals[row*2:]))
			if dLocal >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			bitIdx := uint(groupBase[gc] + d)
			wordIdx := bitIdx >> 6
			mask := uint64(1) << (bitIdx & 63)
			if (atomicBits[wordIdx].Load() & mask) == 0 {
				atomicBits[wordIdx].Or(mask)
			}
		}
	default:
		dVals := distinctColumn.values[:rows*4]
		for _, row := range batch {
			gc := gVals[row]
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := binary.LittleEndian.Uint32(dVals[row*4:])
			if int(dLocal) >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			bitIdx := uint(groupBase[gc] + d)
			wordIdx := bitIdx >> 6
			mask := uint64(1) << (bitIdx & 63)
			if (atomicBits[wordIdx].Load() & mask) == 0 {
				atomicBits[wordIdx].Or(mask)
			}
		}
	}
	return len(batch) * 2, nil
}

func reduceGroupDistinctAllCode1Atomic(
	rows int,
	gVals []byte,
	distinctColumn QueryReadyExecutionColumnView,
	groupMap, groupBase *[256]int,
	distinctTranslation []int,
	localCounts []int,
	atomicBits []atomic.Uint64,
) (int, error) {
	gVals = gVals[:rows]
	dLen := len(distinctTranslation)
	switch distinctColumn.codeWidth {
	case 1:
		dVals := distinctColumn.values[:rows]
		for row, gc := range gVals {
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(dVals[row])
			if dLocal >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			bitIdx := uint(groupBase[gc] + d)
			wordIdx := bitIdx >> 6
			mask := uint64(1) << (bitIdx & 63)
			if (atomicBits[wordIdx].Load() & mask) == 0 {
				atomicBits[wordIdx].Or(mask)
			}
		}
	case 2:
		dVals := distinctColumn.values[:rows*2]
		for row, gc := range gVals {
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := int(binary.LittleEndian.Uint16(dVals[row*2:]))
			if dLocal >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			bitIdx := uint(groupBase[gc] + d)
			wordIdx := bitIdx >> 6
			mask := uint64(1) << (bitIdx & 63)
			if (atomicBits[wordIdx].Load() & mask) == 0 {
				atomicBits[wordIdx].Or(mask)
			}
		}
	default:
		dVals := distinctColumn.values[:rows*4]
		for row, gc := range gVals {
			g := groupMap[gc]
			if g < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", gc)
			}
			dLocal := binary.LittleEndian.Uint32(dVals[row*4:])
			if int(dLocal) >= dLen {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			d := distinctTranslation[dLocal]
			if d < 0 {
				return 0, fmt.Errorf("typedcolumn: query-ready direct distinct code=%d outside domain", dLocal)
			}
			localCounts[g]++
			bitIdx := uint(groupBase[gc] + d)
			wordIdx := bitIdx >> 6
			mask := uint64(1) << (bitIdx & 63)
			if (atomicBits[wordIdx].Load() & mask) == 0 {
				atomicBits[wordIdx].Or(mask)
			}
		}
	}
	return rows * 2, nil
}

func (r *QueryReadyOperator) runDirectGroupCountPred1Parallel(stats QueryReadyExecutionStats, workers int) (queryReadyFusedParallelResult, bool) {
	if len(r.predicates) != 1 {
		return queryReadyFusedParallelResult{}, false
	}
	groups := len(r.counts)
	const maxParallelGroupCountBytes = int64(64 << 20)
	if perWorkerBytes := int64(groups) * int64(unsafe.Sizeof(int(0))); perWorkerBytes > 0 {
		maxWorkers := int(maxParallelGroupCountBytes / perWorkerBytes)
		if workers > maxWorkers {
			workers = maxWorkers
		}
	}
	if workers < 2 {
		return queryReadyFusedParallelResult{}, false
	}
	for partIndex := range r.parts {
		part := &r.parts[partIndex]
		rows := part.part.Descriptor.RowCount
		if len(part.predicates) != 1 || partIndex >= len(r.groupDomain.byPart) {
			return queryReadyFusedParallelResult{}, false
		}
		pred := &part.predicates[0]
		if pred.allowed8 == nil || len(pred.column.absent) != 0 ||
			pred.column.kind != QueryReadyExecutionColumnCode || pred.column.codeWidth != 1 ||
			len(pred.column.values) < rows {
			return queryReadyFusedParallelResult{}, false
		}
		groupCol := part.direct[r.groupProjected]
		if groupCol.kind != QueryReadyExecutionColumnCode || len(groupCol.absent) != 0 ||
			len(groupCol.values) < rows*groupCol.codeWidth {
			return queryReadyFusedParallelResult{}, false
		}
	}
	started := time.Now()
	workerCounts := make([][]int, workers)
	workerErrs := make([]error, workers)
	workerCodes := make([]int, workers)
	workerMatched := make([]int, workers)
	var wg sync.WaitGroup
	wg.Add(workers - 1)
	runWorker := func(worker int) {
		if worker != 0 {
			defer wg.Done()
		}
		localCounts := make([]int, groups)
		translated := 0
		matched := 0
		for partIndex := worker; partIndex < len(r.parts); partIndex += workers {
			part := &r.parts[partIndex]
			rows := part.part.Descriptor.RowCount
			pred := &part.predicates[0]
			pAllowed := pred.allowed8
			pVals := pred.column.values[:rows]
			groupCol := part.direct[r.groupProjected]
			groupTranslation := r.groupDomain.byPart[partIndex]
			tLen := len(groupTranslation)
			if groupCol.codeWidth == 1 {
				var c0 [256]int
				gVals := groupCol.values[:rows]
				for i := 0; i < rows; i++ {
					if pAllowed[pVals[i]] {
						c0[gVals[i]]++
						matched++
					}
				}
				for code := 0; code < 256; code++ {
					cnt := c0[code]
					if cnt == 0 {
						continue
					}
					if code >= tLen || groupTranslation[code] < 0 {
						workerErrs[worker] = fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", code)
						return
					}
					localCounts[groupTranslation[code]] += cnt
					translated += cnt
				}
			} else {
				for i := 0; i < rows; i++ {
					if !pAllowed[pVals[i]] {
						continue
					}
					matched++
					local := int(groupCol.codeAtUnchecked(i))
					if local >= tLen || groupTranslation[local] < 0 {
						workerErrs[worker] = fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", local)
						return
					}
					localCounts[groupTranslation[local]]++
					translated++
				}
			}
		}
		workerCounts[worker] = localCounts
		workerCodes[worker] = translated
		workerMatched[worker] = matched
	}
	for w := 1; w < workers; w++ {
		go runWorker(w)
	}
	runWorker(0)
	wg.Wait()
	elapsed := time.Since(started).Nanoseconds()
	for w := range workerErrs {
		if workerErrs[w] != nil {
			return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: workerErrs[w]}, true
		}
		for g, c := range workerCounts[w] {
			r.counts[g] += c
		}
		stats.CodeTranslations += workerCodes[w]
		stats.RowsMatched += workerMatched[w]
	}
	for i := range r.parts {
		part := &r.parts[i]
		rows := part.part.Descriptor.RowCount
		stats.RowsScanned += rows
		if part.role == PartRoleBase {
			stats.BaseRowsScanned += rows
		} else {
			stats.DeltaRowsScanned += rows
		}
		for _, col := range part.direct {
			stats.DecodedBytes += int64(len(col.values) + len(col.absent))
		}
	}
	stats.ReductionNanos += elapsed
	stats.BaseScanNanos += elapsed
	shapeStart := time.Now()
	if err := r.shapeGroups(0, &stats); err != nil {
		stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
		return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: err}, true
	}
	stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
	orderStart := time.Now()
	r.orderAndLimit()
	stats.OrderingTopKNanos = time.Since(orderStart).Nanoseconds()
	stats.GroupsReturned = len(r.resultGroups)
	stats.ScratchBytes = r.scratchBytes()
	return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Groups: r.resultGroups, Stats: stats}}, true
}

func (r *QueryReadyOperator) runDirectGroupInt64Parallel(stats QueryReadyExecutionStats, workers int) (queryReadyFusedParallelResult, bool) {
	numPreds := len(r.predicates)
	if numPreds > 1 {
		return queryReadyFusedParallelResult{}, false
	}
	kind := r.request.Kind
	groups := len(r.int64Values)
	seenWords := (groups + 63) / 64
	if groups == 0 || len(r.seenBits) < seenWords {
		return queryReadyFusedParallelResult{}, false
	}
	const maxParallelGroupInt64Bytes = int64(64 << 20)
	if perWorkerBytes := int64(groups)*8 + int64(seenWords)*8; perWorkerBytes > 0 {
		maxWorkers := int(maxParallelGroupInt64Bytes / perWorkerBytes)
		if workers > maxWorkers {
			workers = maxWorkers
		}
	}
	if workers < 2 {
		return queryReadyFusedParallelResult{}, false
	}
	for partIndex := range r.parts {
		part := &r.parts[partIndex]
		rows := part.part.Descriptor.RowCount
		if len(part.predicates) != numPreds || partIndex >= len(r.groupDomain.byPart) {
			return queryReadyFusedParallelResult{}, false
		}
		if numPreds == 1 {
			pred := &part.predicates[0]
			if pred.allowed8 == nil || len(pred.column.absent) != 0 ||
				pred.column.kind != QueryReadyExecutionColumnCode || pred.column.codeWidth != 1 ||
				len(pred.column.values) < rows {
				return queryReadyFusedParallelResult{}, false
			}
		}
		groupCol := part.direct[r.groupProjected]
		valCol := part.direct[r.valueProjected]
		if groupCol.kind != QueryReadyExecutionColumnCode || len(groupCol.absent) != 0 ||
			len(groupCol.values) < rows*groupCol.codeWidth {
			return queryReadyFusedParallelResult{}, false
		}
		if valCol.kind != QueryReadyExecutionColumnInt64 || len(valCol.absent) != 0 ||
			len(valCol.values) < rows*8 {
			return queryReadyFusedParallelResult{}, false
		}
	}

	started := time.Now()
	workerVals := make([][]int64, workers)
	workerNeg := make([][]int64, workers)
	workerSeen := make([][]uint64, workers)
	workerErrs := make([]error, workers)
	workerCodes := make([]int, workers)
	workerMatched := make([]int, workers)
	var wg sync.WaitGroup
	wg.Add(workers - 1)

	runWorker := func(worker int) {
		if worker != 0 {
			defer wg.Done()
		}
		localVals := make([]int64, groups)
		var localNeg []int64
		if kind == QueryReadyOperatorGroupSumInt64 {
			localNeg = make([]int64, groups)
		}
		localSeen := make([]uint64, seenWords)
		translated := 0
		matched := 0
		for partIndex := worker; partIndex < len(r.parts); partIndex += workers {
			part := &r.parts[partIndex]
			rows := part.part.Descriptor.RowCount
			groupCol := part.direct[r.groupProjected]
			valCol := part.direct[r.valueProjected]
			groupTranslation := r.groupDomain.byPart[partIndex]
			tLen := len(groupTranslation)
			vBytes := valCol.values[:rows*8]
			var pAllowed *[256]bool
			var pVals []byte
			if numPreds == 1 {
				pAllowed = part.predicates[0].allowed8
				pVals = part.predicates[0].column.values[:rows]
			}

			if groupCol.codeWidth == 1 {
				gVals := groupCol.values[:rows]
				var pAcc [256]int64
				var pNeg [256]int64
				var pCnt [256]int
				switch kind {
				case QueryReadyOperatorGroupSumInt64:
					if numPreds == 0 {
						for i := 0; i < rows; i++ {
							c := gVals[i]
							v := int64(binary.LittleEndian.Uint64(vBytes[i*8:]))
							if v >= 0 {
								next := pAcc[c] + v
								if next < 0 {
									workerErrs[worker] = ErrQueryReadyInt64SumOverflow
									return
								}
								pAcc[c] = next
							} else {
								next := pNeg[c] + v
								if next >= 0 {
									workerErrs[worker] = ErrQueryReadyInt64SumOverflow
									return
								}
								pNeg[c] = next
							}
							pCnt[c]++
						}
						matched += rows
					} else {
						for i := 0; i < rows; i++ {
							if !pAllowed[pVals[i]] {
								continue
							}
							c := gVals[i]
							v := int64(binary.LittleEndian.Uint64(vBytes[i*8:]))
							if v >= 0 {
								next := pAcc[c] + v
								if next < 0 {
									workerErrs[worker] = ErrQueryReadyInt64SumOverflow
									return
								}
								pAcc[c] = next
							} else {
								next := pNeg[c] + v
								if next >= 0 {
									workerErrs[worker] = ErrQueryReadyInt64SumOverflow
									return
								}
								pNeg[c] = next
							}
							pCnt[c]++
							matched++
						}
					}
				case QueryReadyOperatorGroupMaxInt64:
					for c := range pAcc {
						pAcc[c] = math.MinInt64
					}
					if numPreds == 0 {
						for i := 0; i < rows; i++ {
							c := gVals[i]
							v := int64(binary.LittleEndian.Uint64(vBytes[i*8:]))
							if v > pAcc[c] {
								pAcc[c] = v
							}
							pCnt[c]++
						}
						matched += rows
					} else {
						for i := 0; i < rows; i++ {
							if !pAllowed[pVals[i]] {
								continue
							}
							c := gVals[i]
							v := int64(binary.LittleEndian.Uint64(vBytes[i*8:]))
							if v > pAcc[c] {
								pAcc[c] = v
							}
							pCnt[c]++
							matched++
						}
					}
				case QueryReadyOperatorGroupMinInt64:
					for c := range pAcc {
						pAcc[c] = math.MaxInt64
					}
					if numPreds == 0 {
						for i := 0; i < rows; i++ {
							c := gVals[i]
							v := int64(binary.LittleEndian.Uint64(vBytes[i*8:]))
							if v < pAcc[c] {
								pAcc[c] = v
							}
							pCnt[c]++
						}
						matched += rows
					} else {
						for i := 0; i < rows; i++ {
							if !pAllowed[pVals[i]] {
								continue
							}
							c := gVals[i]
							v := int64(binary.LittleEndian.Uint64(vBytes[i*8:]))
							if v < pAcc[c] {
								pAcc[c] = v
							}
							pCnt[c]++
							matched++
						}
					}
				}
				for code := 0; code < 256; code++ {
					cnt := pCnt[code]
					if cnt == 0 {
						continue
					}
					if code >= tLen || groupTranslation[code] < 0 {
						workerErrs[worker] = fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", code)
						return
					}
					g := groupTranslation[code]
					translated += cnt
					wIdx, bit := g>>6, uint64(1)<<uint(g&63)
					v := pAcc[code]
					if localSeen[wIdx]&bit == 0 {
						localVals[g] = v
						if kind == QueryReadyOperatorGroupSumInt64 {
							localNeg[g] = pNeg[code]
						}
						localSeen[wIdx] |= bit
					} else {
						switch kind {
						case QueryReadyOperatorGroupSumInt64:
							nextPos, okP := addCheckedInt64(localVals[g], v)
							nextNeg, okN := addCheckedInt64(localNeg[g], pNeg[code])
							if !okP || !okN {
								workerErrs[worker] = ErrQueryReadyInt64SumOverflow
								return
							}
							localVals[g] = nextPos
							localNeg[g] = nextNeg
						case QueryReadyOperatorGroupMaxInt64:
							if v > localVals[g] {
								localVals[g] = v
							}
						case QueryReadyOperatorGroupMinInt64:
							if v < localVals[g] {
								localVals[g] = v
							}
						}
					}
				}
			} else {
				for i := 0; i < rows; i++ {
					if numPreds == 1 && !pAllowed[pVals[i]] {
						continue
					}
					matched++
					local := int(groupCol.codeAtUnchecked(i))
					if local >= tLen || groupTranslation[local] < 0 {
						workerErrs[worker] = fmt.Errorf("typedcolumn: query-ready direct group code=%d outside domain", local)
						return
					}
					g := groupTranslation[local]
					translated++
					v := int64(binary.LittleEndian.Uint64(vBytes[i*8:]))
					wIdx, bit := g>>6, uint64(1)<<uint(g&63)
					if kind == QueryReadyOperatorGroupSumInt64 {
						localSeen[wIdx] |= bit
						if v >= 0 {
							next, ok := addCheckedInt64(localVals[g], v)
							if !ok {
								workerErrs[worker] = ErrQueryReadyInt64SumOverflow
								return
							}
							localVals[g] = next
						} else {
							next, ok := addCheckedInt64(localNeg[g], v)
							if !ok {
								workerErrs[worker] = ErrQueryReadyInt64SumOverflow
								return
							}
							localNeg[g] = next
						}
					} else if localSeen[wIdx]&bit == 0 {
						localVals[g] = v
						localSeen[wIdx] |= bit
					} else {
						switch kind {
						case QueryReadyOperatorGroupMaxInt64:
							if v > localVals[g] {
								localVals[g] = v
							}
						case QueryReadyOperatorGroupMinInt64:
							if v < localVals[g] {
								localVals[g] = v
							}
						}
					}
				}
			}
		}
		workerVals[worker] = localVals
		workerNeg[worker] = localNeg
		workerSeen[worker] = localSeen
		workerCodes[worker] = translated
		workerMatched[worker] = matched
	}

	for w := 1; w < workers; w++ {
		go runWorker(w)
	}
	runWorker(0)
	wg.Wait()
	elapsed := time.Since(started).Nanoseconds()
	var mergedNeg []int64
	if kind == QueryReadyOperatorGroupSumInt64 {
		mergedNeg = make([]int64, groups)
	}
	for w := range workerErrs {
		if errors.Is(workerErrs[w], ErrQueryReadyInt64SumOverflow) {
			clear(r.int64Values)
			clear(r.seenBits)
			return queryReadyFusedParallelResult{}, false
		}
		if workerErrs[w] != nil {
			return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: workerErrs[w]}, true
		}
		wVals := workerVals[w]
		wNeg := workerNeg[w]
		wSeen := workerSeen[w]
		for wi, word := range wSeen {
			for word != 0 {
				bitPos := bits.TrailingZeros64(word)
				g := wi*64 + bitPos
				bit := uint64(1) << uint(bitPos)
				word &^= bit
				v := wVals[g]
				if r.seenBits[wi]&bit == 0 {
					r.int64Values[g] = v
					if kind == QueryReadyOperatorGroupSumInt64 {
						mergedNeg[g] = wNeg[g]
					}
					r.seenBits[wi] |= bit
				} else {
					switch kind {
					case QueryReadyOperatorGroupSumInt64:
						nextPos, okP := addCheckedInt64(r.int64Values[g], v)
						nextNeg, okN := addCheckedInt64(mergedNeg[g], wNeg[g])
						if !okP || !okN {
							clear(r.int64Values)
							clear(r.seenBits)
							return queryReadyFusedParallelResult{}, false
						}
						r.int64Values[g] = nextPos
						mergedNeg[g] = nextNeg
					case QueryReadyOperatorGroupMaxInt64:
						if v > r.int64Values[g] {
							r.int64Values[g] = v
						}
					case QueryReadyOperatorGroupMinInt64:
						if v < r.int64Values[g] {
							r.int64Values[g] = v
						}
					}
				}
			}
		}
		stats.CodeTranslations += workerCodes[w]
		stats.RowsMatched += workerMatched[w]
	}
	if kind == QueryReadyOperatorGroupSumInt64 {
		for wi, word := range r.seenBits {
			for word != 0 {
				bitPos := bits.TrailingZeros64(word)
				g := wi*64 + bitPos
				word &^= uint64(1) << uint(bitPos)
				r.int64Values[g] += mergedNeg[g]
			}
		}
	}
	for i := range r.parts {
		part := &r.parts[i]
		rows := part.part.Descriptor.RowCount
		stats.RowsScanned += rows
		if part.role == PartRoleBase {
			stats.BaseRowsScanned += rows
		} else {
			stats.DeltaRowsScanned += rows
		}
		for _, col := range part.direct {
			stats.DecodedBytes += int64(len(col.values) + len(col.absent))
		}
	}
	stats.ReductionNanos += elapsed
	stats.BaseScanNanos += elapsed
	shapeStart := time.Now()
	if err := r.shapeGroups(0, &stats); err != nil {
		stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
		return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: err}, true
	}
	stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()
	orderStart := time.Now()
	r.orderAndLimit()
	stats.OrderingTopKNanos = time.Since(orderStart).Nanoseconds()
	stats.GroupsReturned = len(r.resultGroups)
	stats.ScratchBytes = r.scratchBytes()
	return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Groups: r.resultGroups, Stats: stats}}, true
}
