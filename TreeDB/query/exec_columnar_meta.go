package query

import (
	"context"
	"errors"

	"github.com/snissn/gomap/TreeDB/collections"
)

func recordColumnarScanStats(stats *ExecutionStats, scanStats collections.ColumnarBatchScanStats) {
	if stats == nil {
		return
	}
	if scanStats.PartsTotal > 0 {
		stats.PartsTotal += scanStats.PartsTotal
	} else {
		stats.PartsTotal += scanStats.PartsScanned + scanStats.PartsPruned
	}
	stats.PartsPruned += scanStats.PartsPruned
}

// tryExecColumnarMetadataAggs answers unfiltered global aggregates directly from
// typedcolumn part metadata (ColumnStats for integer COUNT/SUM/AVG/MIN/MAX
// including 128-bit overflow-safe SUM/AVG, and dictionary metadata for string /
// DATE / TIMESTAMP MIN/MAX) without decoding column data payloads.
func (cp *CompiledPlan) tryExecColumnarMetadataAggs(ctx context.Context, maxScan int64, stats *ExecutionStats) ([]Row, bool, error) {
	if len(cp.groupKeys) != 0 || cp.filterExpr != nil || len(cp.preProject) != 0 || len(cp.groupAggs) == 0 {
		return nil, false, nil
	}
	specs := make([]collections.ColumnMetadataAggSpec, len(cp.groupAggs))
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggCountStar}
		case AggCount:
			if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
				return nil, false, nil
			}
			specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggCount, Column: cp.columnarFields[a.fastSlot]}
		case AggSum:
			if a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
				return nil, false, nil
			}
			colName := cp.columnarFields[a.fastSlot]
			switch a.fastKind {
			case aggFastField:
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSum, Column: colName}
			case aggFastFieldAddInt:
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSumAddConst, Column: colName, Const: a.fastConst}
			case aggFastFieldSubInt:
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSumSubConst, Column: colName, Const: a.fastConst}
			case aggFastFieldMulInt:
				specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggSumMulConst, Column: colName, Const: a.fastConst}
			default:
				return nil, false, nil
			}
		case AggAvg:
			if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
				return nil, false, nil
			}
			specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggAvg, Column: cp.columnarFields[a.fastSlot]}
		case AggMin:
			if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
				return nil, false, nil
			}
			specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggMin, Column: cp.columnarFields[a.fastSlot]}
		case AggMax:
			if a.fastKind != aggFastField || a.fastSlot < 0 || a.fastSlot >= len(cp.columnarFields) {
				return nil, false, nil
			}
			specs[i] = collections.ColumnMetadataAggSpec{Op: collections.ColumnMetadataAggMax, Column: cp.columnarFields[a.fastSlot]}
		default:
			return nil, false, nil
		}
	}

	res, err := cp.col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if maxScan > 0 && res.RowsExamined > maxScan {
		return nil, false, ErrScanLimitExceeded
	}
	tup := make([]Value, len(res.Values))
	for i, v := range res.Values {
		if !v.HasValue {
			tup[i] = NullValue()
		} else if v.IsString {
			tup[i] = StringValue(v.String)
		} else if v.IsFloat {
			if i < len(cp.groupAggs) && cp.groupAggs[i].op == AggSum {
				return nil, false, nil
			}
			tup[i] = Float64Value(v.Float64)
		} else {
			tup[i] = Int64Value(v.Int64)
		}
	}
	stats.RowsExamined = res.RowsExamined
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	stats.GroupsCreated = 1
	stats.PartsTotal = res.PartsScanned
	stats.PartsPruned = res.PartsScanned
	rows, err := cp.finalizeGroupedTuples(ctx, [][]Value{tup}, stats)
	return rows, true, err
}
