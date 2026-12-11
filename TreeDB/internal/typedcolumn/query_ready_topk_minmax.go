package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const queryReadyDynamicTopKMaxK = 1024

func (r *QueryReadyOperator) usesDynamicTopKMinMaxPushdown() bool {
	if r == nil || r.request.TopK <= 0 || r.request.TopK > queryReadyDynamicTopKMaxK {
		return false
	}
	switch r.request.Kind {
	case QueryReadyOperatorGroupMinInt64:
		return r.request.Order == QueryReadyOrderInt64Asc
	case QueryReadyOperatorGroupMaxInt64:
		return r.request.Order == QueryReadyOrderInt64Desc
	default:
		return false
	}
}

type queryReadyTopKOrderKey struct {
	column string
	isMin  bool
}

type queryReadyTopKPartPlan struct {
	partIndex  int
	hasZoneMap bool
	minVal     int64
	maxVal     int64
}

func partValueInt64ZoneMap(part *ColumnPart, colName string) (minVal, maxVal int64, ok bool) {
	if part == nil || colName == "" {
		return 0, 0, false
	}
	col, found := part.Columns[colName]
	if !found || len(col.Blocks) == 0 {
		return 0, 0, false
	}
	minVal = math.MaxInt64
	maxVal = math.MinInt64
	for i := range col.Blocks {
		g := col.Blocks[i].Granule
		if !g.HasMinMax {
			return 0, 0, false
		}
		if g.Min < minVal {
			minVal = g.Min
		}
		if g.Max > maxVal {
			maxVal = g.Max
		}
		if g.DefaultCount > 0 {
			if 0 < minVal {
				minVal = 0
			}
			if 0 > maxVal {
				maxVal = 0
			}
		}
	}
	return minVal, maxVal, true
}

func buildDynamicTopKPartOrder(parts []queryReadyExecutionPart, valueCol string, isMin bool) []queryReadyTopKPartPlan {
	plan := make([]queryReadyTopKPartPlan, len(parts))
	for i := range parts {
		minV, maxV, ok := partValueInt64ZoneMap(parts[i].part, valueCol)
		plan[i] = queryReadyTopKPartPlan{
			partIndex:  i,
			hasZoneMap: ok,
			minVal:     minV,
			maxVal:     maxV,
		}
	}
	// Put non-zone-mapped parts first so they are always scanned, followed by
	// zone-mapped parts ordered best-first (ascending minVal for MIN, descending
	// maxVal for MAX) so the cutoff tightens immediately and trailing parts prune.
	slices.SortStableFunc(plan, func(a, b queryReadyTopKPartPlan) int {
		if a.hasZoneMap != b.hasZoneMap {
			if !a.hasZoneMap {
				return -1
			}
			return 1
		}
		if !a.hasZoneMap {
			return a.partIndex - b.partIndex
		}
		if isMin {
			if a.minVal < b.minVal {
				return -1
			}
			if a.minVal > b.minVal {
				return 1
			}
		} else {
			if a.maxVal > b.maxVal {
				return -1
			}
			if a.maxVal < b.maxVal {
				return 1
			}
		}
		return a.partIndex - b.partIndex
	})
	return plan
}

func (r *QueryReadyBaseDeltaReader) topKPartOrder(parts []queryReadyExecutionPart, valueCol string, isMin bool) []queryReadyTopKPartPlan {
	if r == nil || r.reader == nil || len(parts) != len(r.reader.parts) {
		return buildDynamicTopKPartOrder(parts, valueCol, isMin)
	}
	for i := range parts {
		if parts[i].part != r.reader.parts[i].Part {
			return buildDynamicTopKPartOrder(parts, valueCol, isMin)
		}
	}
	key := queryReadyTopKOrderKey{column: valueCol, isMin: isMin}
	r.domainMu.Lock()
	if cached, ok := r.topKPartOrders[key]; ok {
		r.domainMu.Unlock()
		return cached
	}
	r.domainMu.Unlock()

	plan := buildDynamicTopKPartOrder(parts, valueCol, isMin)

	r.domainMu.Lock()
	if r.topKPartOrders == nil {
		r.topKPartOrders = make(map[queryReadyTopKOrderKey][]queryReadyTopKPartPlan)
	}
	if existing, ok := r.topKPartOrders[key]; ok {
		r.domainMu.Unlock()
		return existing
	}
	r.topKPartOrders[key] = plan
	r.domainMu.Unlock()
	return plan
}

type queryReadyDynamicTopKState struct {
	isMin       bool
	topK        int
	domain      *queryReadyExecutionDomain
	cutoff      atomic.Int64
	hasFullK    atomic.Bool
	mu          sync.Mutex
	bestByGroup map[int]int64
	worstGroup  int
	worstVal    int64
	worstKey    string
}

func newQueryReadyDynamicTopKState(isMin bool, topK int, domain *queryReadyExecutionDomain) *queryReadyDynamicTopKState {
	s := &queryReadyDynamicTopKState{
		isMin:       isMin,
		topK:        topK,
		domain:      domain,
		bestByGroup: make(map[int]int64, topK+1),
		worstGroup:  -1,
	}
	if isMin {
		s.cutoff.Store(math.MaxInt64)
	} else {
		s.cutoff.Store(math.MinInt64)
	}
	return s
}

func (s *queryReadyDynamicTopKState) isBetter(valA int64, keyA string, valB int64, keyB string) bool {
	if valA != valB {
		if s.isMin {
			return valA < valB
		}
		return valA > valB
	}
	return keyA < keyB
}

func (s *queryReadyDynamicTopKState) recomputeWorstLocked() {
	first := true
	var wg int
	var wv int64
	var wk string
	for g, v := range s.bestByGroup {
		k := s.domain.valueAt(g)
		if first || s.isBetter(wv, wk, v, k) {
			first = false
			wg, wv, wk = g, v, k
		}
	}
	s.worstGroup = wg
	s.worstVal = wv
	s.worstKey = wk
	s.cutoff.Store(wv)
	s.hasFullK.Store(true)
}

// offer records a candidate (group, value) pair while retaining strictly at most
// topK distinct groups under the exact (value ASC/DESC, Key ASC) ordering.
// Keeping at most topK entries bounds both memory and mutex work to O(topK)
// even when all rows share the same value (high-cardinality ties at cutoff).
func (s *queryReadyDynamicTopKState) offer(group int, val int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	full := s.hasFullK.Load()
	if full {
		if s.isMin {
			if val > s.worstVal {
				return
			}
		} else {
			if val < s.worstVal {
				return
			}
		}
	}

	if existing, ok := s.bestByGroup[group]; ok {
		if s.isMin {
			if val >= existing {
				return
			}
		} else {
			if val <= existing {
				return
			}
		}
		s.bestByGroup[group] = val
		if full && group == s.worstGroup {
			s.recomputeWorstLocked()
		}
		return
	}

	if !full {
		s.bestByGroup[group] = val
		if len(s.bestByGroup) == s.topK {
			s.recomputeWorstLocked()
		}
		return
	}

	// Map already holds exactly topK distinct groups. For val == worstVal,
	// only admit group if its key strictly precedes worstKey (Key ASC tie-break).
	key := s.domain.valueAt(group)
	if !s.isBetter(val, key, s.worstVal, s.worstKey) {
		return
	}
	delete(s.bestByGroup, s.worstGroup)
	s.bestByGroup[group] = val
	s.recomputeWorstLocked()
}

func directRowAbsent(absent []byte, row int) bool {
	return len(absent) != 0 && absent[row>>3]&(uint8(1)<<uint(row&7)) != 0
}

func translateDirectSingleRow(row int, col QueryReadyExecutionColumnView, translation []int, emptyGlobal int) (int, error) {
	if directRowAbsent(col.absent, row) {
		return emptyGlobal, nil
	}
	var local uint
	switch col.codeWidth {
	case 1:
		local = uint(col.values[row])
	case 2:
		local = uint(binary.LittleEndian.Uint16(col.values[row*2:]))
	case 4:
		local = uint(binary.LittleEndian.Uint32(col.values[row*4:]))
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported direct code width %d", col.codeWidth)
	}
	if local >= uint(len(translation)) {
		return 0, fmt.Errorf("typedcolumn: query-ready topk direct group code=%d outside domain", local)
	}
	g := translation[local]
	if g < 0 {
		return 0, fmt.Errorf("typedcolumn: query-ready topk direct group code=%d outside domain", local)
	}
	return g, nil
}

func (r *QueryReadyOperator) canRunDirectTopKMinMax() bool {
	if !r.usesDynamicTopKMinMaxPushdown() || len(r.parts) == 0 {
		return false
	}
	for partIndex := range r.parts {
		part := &r.parts[partIndex]
		rows := part.part.Descriptor.RowCount
		if len(part.predicates) != len(r.predicates) || partIndex >= len(r.groupDomain.byPart) {
			return false
		}
		for predIdx := range part.predicates {
			pred := &part.predicates[predIdx]
			if pred.allowed8 == nil || len(pred.column.values) < rows {
				return false
			}
		}
		groupCol := part.direct[r.groupProjected]
		valueCol := part.direct[r.valueProjected]
		if groupCol.kind != QueryReadyExecutionColumnCode || valueCol.kind != QueryReadyExecutionColumnInt64 ||
			groupCol.rows < rows || valueCol.rows < rows ||
			len(groupCol.values) < rows*groupCol.codeWidth || len(valueCol.values) < rows*8 ||
			len(valueCol.absent) != 0 {
			return false
		}
	}
	return true
}

func (r *QueryReadyOperator) runDirectTopKMinMax(stats QueryReadyExecutionStats) (queryReadyFusedParallelResult, bool) {
	if !r.canRunDirectTopKMinMax() {
		return queryReadyFusedParallelResult{}, false
	}
	isMin := r.request.Kind == QueryReadyOperatorGroupMinInt64
	partOrder := r.reader.topKPartOrder(r.parts, r.request.ValueColumn, isMin)
	state := newQueryReadyDynamicTopKState(isMin, r.request.TopK, &r.groupDomain)

	workers := min(runtime.GOMAXPROCS(0), len(partOrder))
	if workers < 1 {
		workers = 1
	}

	var nextOrderIdx atomic.Int64
	workerErrs := make([]error, workers)
	workerRowsScanned := make([]int, workers)
	workerBaseRows := make([]int, workers)
	workerDeltaRows := make([]int, workers)
	workerRowsMatched := make([]int, workers)
	workerCodes := make([]int, workers)
	workerDecodedBytes := make([]int64, workers)

	skipEmpty := r.request.SkipEmptyGroupKey
	emptyGlobal := r.groupDomain.emptyGlobal
	numPreds := len(r.predicates)

	started := time.Now()
	var wg sync.WaitGroup
	wg.Add(workers - 1)

	runWorker := func(worker int) {
		if worker != 0 {
			defer wg.Done()
		}
		var matchBuf [queryReadyDirectMatchBatchSize]int
		rowsScanned := 0
		baseRows := 0
		deltaRows := 0
		rowsMatched := 0
		codesTranslated := 0
		var decodedBytes int64

		for {
			orderPos := int(nextOrderIdx.Add(1) - 1)
			if orderPos >= len(partOrder) {
				break
			}
			pp := partOrder[orderPos]
			if pp.hasZoneMap && state.hasFullK.Load() {
				curCutoff := state.cutoff.Load()
				if (isMin && pp.minVal > curCutoff) || (!isMin && pp.maxVal < curCutoff) {
					// Remaining zone-mapped parts in partOrder have minVal >= pp.minVal
					// (for MIN) or maxVal <= pp.maxVal (for MAX), so none can enter Top-K.
					break
				}
			}

			part := &r.parts[pp.partIndex]
			rows := part.part.Descriptor.RowCount
			rowsScanned += rows
			if part.role == PartRoleBase {
				baseRows += rows
			} else {
				deltaRows += rows
			}
			for _, col := range part.direct {
				decodedBytes += int64(len(col.values) + len(col.absent))
			}

			groupCol := part.direct[r.groupProjected]
			valueCol := part.direct[r.valueProjected]
			groupTranslation := r.groupDomain.byPart[pp.partIndex]
			valBytes := valueCol.values[:rows*8]
			cutoff := state.cutoff.Load()

			processBatch := func(batch []int) error {
				cutoff = state.cutoff.Load()
				if isMin {
					for _, row := range batch {
						v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
						if v > cutoff {
							continue
						}
						g, err := translateDirectSingleRow(row, groupCol, groupTranslation, emptyGlobal)
						if err != nil {
							return err
						}
						codesTranslated++
						if skipEmpty && g == emptyGlobal {
							continue
						}
						state.offer(g, v)
						cutoff = state.cutoff.Load()
					}
				} else {
					for _, row := range batch {
						v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
						if v < cutoff {
							continue
						}
						g, err := translateDirectSingleRow(row, groupCol, groupTranslation, emptyGlobal)
						if err != nil {
							return err
						}
						codesTranslated++
						if skipEmpty && g == emptyGlobal {
							continue
						}
						state.offer(g, v)
						cutoff = state.cutoff.Load()
					}
				}
				return nil
			}

			switch numPreds {
			case 0:
				rowsMatched += rows
				for row := 0; row < rows; row++ {
					if row&255 == 0 {
						cutoff = state.cutoff.Load()
					}
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					if (isMin && v > cutoff) || (!isMin && v < cutoff) {
						continue
					}
					g, err := translateDirectSingleRow(row, groupCol, groupTranslation, emptyGlobal)
					if err != nil {
						workerErrs[worker] = err
						return
					}
					codesTranslated++
					if skipEmpty && g == emptyGlobal {
						continue
					}
					state.offer(g, v)
					cutoff = state.cutoff.Load()
				}
			case 1:
				p0 := &part.predicates[0]
				a0 := p0.allowed8
				v0 := p0.column.values[:rows]
				abs0 := p0.column.absent
				emp0 := p0.emptyAllowed
				for row := 0; row < rows; row++ {
					if row&255 == 0 {
						cutoff = state.cutoff.Load()
					}
					if directRowAbsent(abs0, row) {
						if !emp0 {
							continue
						}
					} else if !a0[v0[row]] {
						continue
					}
					rowsMatched++
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					if (isMin && v > cutoff) || (!isMin && v < cutoff) {
						continue
					}
					g, err := translateDirectSingleRow(row, groupCol, groupTranslation, emptyGlobal)
					if err != nil {
						workerErrs[worker] = err
						return
					}
					codesTranslated++
					if skipEmpty && g == emptyGlobal {
						continue
					}
					state.offer(g, v)
					cutoff = state.cutoff.Load()
				}
			case 3:
				p0, p1, p2 := &part.predicates[0], &part.predicates[1], &part.predicates[2]
				for cursor := 0; cursor < rows; {
					var n int
					cursor, n = nextMatchedDirectBatch3(cursor, rows, p0, p1, p2, matchBuf[:])
					if n == 0 {
						break
					}
					rowsMatched += n
					if err := processBatch(matchBuf[:n]); err != nil {
						workerErrs[worker] = err
						return
					}
				}
			default:
				for row := 0; row < rows; row++ {
					if row&255 == 0 {
						cutoff = state.cutoff.Load()
					}
					matched := true
					for predIdx := range part.predicates {
						p := &part.predicates[predIdx]
						if directRowAbsent(p.column.absent, row) {
							if !p.emptyAllowed {
								matched = false
								break
							}
							continue
						}
						if !p.allowed8[p.column.values[row]] {
							matched = false
							break
						}
					}
					if !matched {
						continue
					}
					rowsMatched++
					v := int64(binary.LittleEndian.Uint64(valBytes[row*8:]))
					if (isMin && v > cutoff) || (!isMin && v < cutoff) {
						continue
					}
					g, err := translateDirectSingleRow(row, groupCol, groupTranslation, emptyGlobal)
					if err != nil {
						workerErrs[worker] = err
						return
					}
					codesTranslated++
					if skipEmpty && g == emptyGlobal {
						continue
					}
					state.offer(g, v)
					cutoff = state.cutoff.Load()
				}
			}
		}

		workerRowsScanned[worker] = rowsScanned
		workerBaseRows[worker] = baseRows
		workerDeltaRows[worker] = deltaRows
		workerRowsMatched[worker] = rowsMatched
		workerCodes[worker] = codesTranslated
		workerDecodedBytes[worker] = decodedBytes
	}

	for w := 1; w < workers; w++ {
		go runWorker(w)
	}
	runWorker(0)
	wg.Wait()
	elapsed := time.Since(started).Nanoseconds()

	for w := range workerErrs {
		if err := workerErrs[w]; err != nil {
			stats.FusedPredicateReductionExecutions = 1
			stats.FusedPredicateReductionWorkers = workers
			stats.FusedPredicateReductionNanos = elapsed
			return queryReadyFusedParallelResult{result: QueryReadyOperatorResult{Stats: stats}, err: err}, true
		}
		stats.RowsScanned += workerRowsScanned[w]
		stats.BaseRowsScanned += workerBaseRows[w]
		stats.DeltaRowsScanned += workerDeltaRows[w]
		stats.RowsMatched += workerRowsMatched[w]
		stats.CodeTranslations += workerCodes[w]
		stats.DecodedBytes += workerDecodedBytes[w]
	}

	stats.FusedPredicateReductionExecutions = 1
	stats.FusedPredicateReductionWorkers = workers
	stats.FusedPredicateReductionNanos = elapsed
	if stats.DeltaRowsScanned == 0 {
		stats.BaseScanNanos = elapsed
	} else if stats.BaseRowsScanned == 0 {
		stats.DeltaMergeNanos = elapsed
	} else {
		stats.BaseScanNanos = elapsed / 2
		stats.DeltaMergeNanos = elapsed - stats.BaseScanNanos
	}

	shapeStart := time.Now()
	r.resultGroups = r.resultGroups[:0]
	for g, v := range state.bestByGroup {
		if skipEmpty && g == emptyGlobal {
			continue
		}
		r.resultGroups = append(r.resultGroups, QueryReadyOperatorGroup{
			Key:   r.groupDomain.valueAt(g),
			Int64: v,
		})
	}
	stats.GroupsConsidered = len(r.resultGroups)
	stats.GroupingNanos = time.Since(shapeStart).Nanoseconds()

	orderStart := time.Now()
	slices.SortFunc(r.resultGroups, r.compareOrderedGroup)
	if len(r.resultGroups) > r.request.TopK {
		r.resultGroups = r.resultGroups[:r.request.TopK]
	}
	stats.OrderingTopKNanos = time.Since(orderStart).Nanoseconds()
	stats.GroupsReturned = len(r.resultGroups)
	stats.ScratchBytes = r.scratchBytes()

	return queryReadyFusedParallelResult{
		result: QueryReadyOperatorResult{Groups: r.resultGroups, Stats: stats},
	}, true
}
