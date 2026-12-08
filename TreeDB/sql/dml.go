package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const defaultDMLChunkSize = 512

// UpdateStats reports DML execution fast-path counters for UPDATE statements.
type UpdateStats struct {
	TemplateV1PatchStats collections.TemplateV1PatchStats
	BSONSetUsed          int64
	JSONPatchUsed        int64
	ChunksExecuted       int64
}

func (s *UpdateStats) add(other UpdateStats) {
	s.TemplateV1PatchStats.FastPathSpliced += other.TemplateV1PatchStats.FastPathSpliced
	s.TemplateV1PatchStats.TemplateReusedWithoutJSON += other.TemplateV1PatchStats.TemplateReusedWithoutJSON
	s.TemplateV1PatchStats.NewTemplatePrepared += other.TemplateV1PatchStats.NewTemplatePrepared
	s.TemplateV1PatchStats.UnchangedNoOp += other.TemplateV1PatchStats.UnchangedNoOp
	s.BSONSetUsed += other.BSONSetUsed
	s.JSONPatchUsed += other.JSONPatchUsed
	s.ChunksExecuted += other.ChunksExecuted
}

// ExecInsert executes a parsed INSERT statement against the target collection,
// encoding documents to match the collection's DocumentFormat (json, template-v1, bson).
func ExecInsert(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *InsertStmt,
	params []ParamValue,
	defaultFormat collections.DocumentFormat,
) (int64, error) {
	return execInsertWithQueryOpts(ctx, mgr, stmt, params, defaultFormat, query.QueryOptions{})
}

func execInsertWithQueryOpts(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *InsertStmt,
	params []ParamValue,
	defaultFormat collections.DocumentFormat,
	qOpts query.QueryOptions,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var vwErr error
	stmt, vwErr = rewriteInsertForView(ctx, mgr, stmt)
	if vwErr != nil {
		return 0, vwErr
	}
	selectColCount := -1
	if stmt.Select != nil {
		colCount, selRows, err := materializeSelectForInsert(ctx, mgr, stmt.Select, params, qOpts)
		if err != nil {
			return 0, err
		}
		selectColCount = colCount
		copied := *stmt
		copied.Select = nil
		copied.Rows = valuesToLiteralExprRows(selRows)
		stmt = &copied
	}
	if isReservedInternalCollection(stmt.Table) {
		return 0, fmt.Errorf("treedb/sql: cannot INSERT into reserved collection %q", stmt.Table)
	}
	hasTrigs := tableHasTriggers(mgr, stmt.Table)
	if hasTrigs {
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingBefore, triggerEventInsert, nil, int64(len(stmt.Rows)), defaultFormat, qOpts, defaultDMLChunkSize); err != nil {
			return 0, err
		}
	}
	n, err := func() (int64, error) {
		unlock, err := acquireTableReadLock(ctx, mgr, stmt.Table)
		if err != nil {
			return 0, err
		}
		defer unlock()
		if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
			return 0, pErr
		} else if isPart {
			return execPartitionedInsert(ctx, mgr, partMeta, stmt, selectColCount, params)
		}
		return execInsertLocked(ctx, mgr, stmt, selectColCount, params, defaultFormat, qOpts)
	}()
	if err != nil {
		return 0, err
	}
	if hasTrigs {
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingAfter, triggerEventInsert, nil, n, defaultFormat, qOpts, defaultDMLChunkSize); err != nil {
			return n, err
		}
	}
	return n, nil
}

func execInsertLocked(ctx context.Context, mgr *collections.CollectionManager, stmt *InsertStmt, selectColCount int, params []ParamValue, defaultFormat collections.DocumentFormat, qOpts query.QueryOptions) (int64, error) {
	if _, isView, err := lookupView(ctx, mgr, stmt.Table); err != nil {
		return 0, err
	} else if isView {
		return 0, fmt.Errorf("%w: cannot INSERT into view %q", ErrUnsupportedSQL, stmt.Table)
	}
	col, err := openOrAutoCreateCollection(mgr, stmt.Table, defaultFormat)
	if err != nil {
		return 0, err
	}
	if stmt.OnConflict != nil {
		return execInsertOnConflictAutocommit(ctx, mgr, stmt, params, selectColCount)
	}
	meta := col.Meta()
	format := normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat)

	effectiveStmt := stmt
	if len(stmt.Columns) == 0 {
		schemaCols := DeclaredSchemaColumns(meta)
		if len(schemaCols) == 0 {
			return 0, fmt.Errorf("treedb/sql: positional INSERT INTO %q requires declared schema columns; specify an explicit column list", stmt.Table)
		}
		if selectColCount >= 0 && selectColCount > len(schemaCols) {
			return 0, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, selectColCount, len(schemaCols))
		}
		for _, row := range stmt.Rows {
			if len(row) > len(schemaCols) {
				return 0, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(schemaCols))
			}
		}
		copied := *stmt
		copied.Columns = schemaCols
		effectiveStmt = &copied
	} else if selectColCount >= 0 && selectColCount != len(stmt.Columns) {
		return 0, fmt.Errorf("%w: INSERT SELECT column count %d does not match target column count %d", ErrSyntax, selectColCount, len(stmt.Columns))
	}

	idColIdx, docColIdx, err := resolveInsertColumnLayout(meta, effectiveStmt)
	if err != nil {
		return 0, err
	}
	if len(effectiveStmt.Rows) == 0 {
		return 0, nil
	}

	// Strict RowSchema tables always insert through execInsertRowSchema so
	// column types, NOT NULL constraints, and PRIMARY KEY identity cannot be
	// bypassed via raw doc/_doc JSON payloads.
	if meta.Options.RowSchema != nil {
		if docColIdx >= 0 {
			return 0, fmt.Errorf("%w: raw %q document insert is not supported on strict row-schema table %q; insert declared columns instead", ErrUnsupportedSQL, effectiveStmt.Columns[docColIdx], effectiveStmt.Table)
		}
		return execInsertRowSchema(ctx, mgr, col, meta.Options.RowSchema, effectiveStmt, params, idColIdx)
	}

	if affected, handled, err := tryExecBulkVectorInsert(ctx, mgr, col, meta, format, effectiveStmt, params, idColIdx, docColIdx); handled {
		return affected, err
	}

	ids, docs, err := prepareInsertDocsWithMgr(ctx, mgr, effectiveStmt, params, format, idColIdx, docColIdx)
	if err != nil {
		return 0, err
	}

	if hasCosineNormalizedF32V1(meta) {
		normIDs, retained, _, typedCols, err := prepareCosineNormalizedF32V1Batch(meta, ids, docs, idColIdx >= 0)
		if err != nil {
			return 0, err
		}
		if _, _, err := col.InsertTypedBatchWithStats(normIDs, retained, typedCols); err != nil {
			return 0, err
		}
		return int64(len(stmt.Rows)), nil
	}

	if format == collections.DocumentFormatTemplateV1 {
		var enc collections.TemplateV1Encoder
		encoded := make([][]byte, len(docs))
		for i, rawJSON := range docs {
			b, err := enc.EncodeDocumentJSON(rawJSON)
			if err != nil {
				return 0, err
			}
			encoded[i] = b
		}
		if _, err := col.InsertBatchWithTemplateV1Encoder(ids, encoded, &enc); err != nil {
			return 0, err
		}
		return int64(len(stmt.Rows)), nil
	}

	if _, err := col.InsertBatch(ids, docs); err != nil {
		return 0, err
	}
	return int64(len(stmt.Rows)), nil
}

// ExecUpdate executes a parsed UPDATE statement using format-aware mutation
// paths (template-v1 patch splicing, BSON $set, or JSON field patching).
func ExecUpdate(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (int64, UpdateStats, error) {
	var stats UpdateStats
	if err := ctx.Err(); err != nil {
		return 0, stats, err
	}
	if chunkSize <= 0 {
		chunkSize = defaultDMLChunkSize
	}
	var vwErr error
	stmt, vwErr = rewriteUpdateForView(ctx, mgr, stmt)
	if vwErr != nil {
		return 0, stats, vwErr
	}
	if isReservedInternalCollection(stmt.Table) {
		return 0, stats, fmt.Errorf("treedb/sql: cannot UPDATE reserved collection %q", stmt.Table)
	}
	hasTrigs := tableHasTriggers(mgr, stmt.Table)
	var updCols []string
	if hasTrigs {
		updCols = updateAssignmentColumns(stmt.Assignments)
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingBefore, triggerEventUpdate, updCols, 1, collections.DocumentFormatJSON, qOpts, chunkSize); err != nil {
			return 0, stats, err
		}
	}
	n, stats, err := execUpdateCore(ctx, mgr, stmt, params, qOpts, chunkSize)
	if err != nil {
		return n, stats, err
	}
	if hasTrigs {
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingAfter, triggerEventUpdate, updCols, n, collections.DocumentFormatJSON, qOpts, chunkSize); err != nil {
			return n, stats, err
		}
	}
	return n, stats, nil
}

func execUpdateCore(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (int64, UpdateStats, error) {
	var stats UpdateStats
	unlock, err := acquireTableReadLock(ctx, mgr, stmt.Table)
	if err != nil {
		return 0, stats, err
	}
	defer unlock()
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return 0, stats, pErr
	} else if isPart {
		return execPartitionedUpdate(ctx, mgr, partMeta, stmt, params, qOpts, chunkSize)
	}
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return 0, stats, err
	}
	meta := col.Meta()
	schema := meta.Options.RowSchema
	if updateAssignmentsTouchPrimaryKey(schema, stmt.Assignments) {
		return 0, stats, fmt.Errorf("%w: updating PRIMARY KEY column requires a transactional connection", ErrUnsupportedSQL)
	}
	format := normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat)

	// Multi-table UPDATE ... FROM execution.
	if stmt.From != nil {
		budget := newMemBudget(qOpts)
		joinRes, err := evalMultiDMLJoin(ctx, mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, params, qOpts, budget, nil)
		if err != nil {
			return 0, stats, err
		}
		allOps, err := evalMultiUpdateOps(joinRes, stmt.Assignments, params, schema)
		if err != nil {
			return 0, stats, err
		}
		for _, rowOps := range allOps {
			if err := validateUpdateOpsEnumColumns(ctx, mgr, stmt.Table, rowOps); err != nil {
				return 0, stats, err
			}
		}
		if len(joinRes.matchedIDs) == 0 {
			return 0, stats, nil
		}
		if format == collections.DocumentFormatTemplateV1 && rowSchemaHasGeneratedCols(schema) {
			return applyUpdateMultiRowWithGeneratedCols(ctx, mgr, col, format, joinRes.matchedIDs, allOps)
		}
		var totalAffected int64
		for i, id := range joinRes.matchedIDs {
			if err := ctx.Err(); err != nil {
				return totalAffected, stats, err
			}
			affected, st, err := applyUpdateSingle(ctx, mgr, col, format, id, allOps[i])
			stats.add(st)
			totalAffected += affected
			if err != nil {
				return totalAffected, stats, err
			}
		}
		return totalAffected, stats, nil
	}

	// Compile assignments into structured patch ops.
	ops, err := compileUpdateOpsWithMgr(ctx, stmt.Assignments, params, schema, mgr, stmt.Table)
	if err != nil {
		return 0, stats, err
	}

	// Fast path: WHERE _id = ? or WHERE <pk_col> = ? (point update, no scan).
	if pointID, ok, err := extractPointIDPredicateForSchema(stmt.Where, params, schema, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias)); err != nil {
		return 0, stats, err
	} else if ok {
		if err := validateDomainIncOpsOnRows(ctx, mgr, col, stmt.Table, [][]byte{pointID}, ops); err != nil {
			return 0, stats, err
		}
		affected, st, err := applyUpdateSingle(ctx, mgr, col, format, pointID, ops)
		stats.add(st)
		return affected, stats, err
	}

	// Query-wide update: resolve matching _ids via TreeDB/query, then mutate in chunks.
	ids, err := resolveMatchingIDs(ctx, col, mgr, stmt.Table, stmt.Alias, stmt.Where, params, qOpts)
	if err != nil {
		return 0, stats, err
	}
	if len(ids) == 0 {
		return 0, stats, nil
	}
	if err := validateDomainIncOpsOnRows(ctx, mgr, col, stmt.Table, ids, ops); err != nil {
		return 0, stats, err
	}
	if format == collections.DocumentFormatTemplateV1 && rowSchemaHasGeneratedCols(schema) {
		affected, st, err := applyUpdateChunkWithGeneratedCols(ctx, mgr, col, format, ids, ops)
		stats.add(st)
		if affected > 0 {
			stats.ChunksExecuted++
		}
		return affected, stats, err
	}

	var totalAffected int64
	for start := 0; start < len(ids); start += chunkSize {
		if err := ctx.Err(); err != nil {
			return totalAffected, stats, err
		}
		end := start + chunkSize
		if end > len(ids) {
			end = len(ids)
		}
		chunk := ids[start:end]
		affected, st, err := applyUpdateChunk(ctx, mgr, col, format, chunk, ops)
		stats.add(st)
		stats.ChunksExecuted++
		totalAffected += affected
		if err != nil {
			return totalAffected, stats, err
		}
	}
	return totalAffected, stats, nil
}

// ExecDelete executes a parsed DELETE statement via fast _id point delete or
// query-resolved chunked DeleteBatch.
func ExecDelete(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *DeleteStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if chunkSize <= 0 {
		chunkSize = defaultDMLChunkSize
	}
	var vwErr error
	stmt, vwErr = rewriteDeleteForView(ctx, mgr, stmt)
	if vwErr != nil {
		return 0, vwErr
	}
	if isReservedInternalCollection(stmt.Table) {
		return 0, fmt.Errorf("treedb/sql: cannot DELETE from reserved collection %q", stmt.Table)
	}
	hasTrigs := tableHasTriggers(mgr, stmt.Table)
	if hasTrigs {
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingBefore, triggerEventDelete, nil, 1, collections.DocumentFormatJSON, qOpts, chunkSize); err != nil {
			return 0, err
		}
	}
	n, err := execDeleteCore(ctx, mgr, stmt, params, qOpts, chunkSize)
	if err != nil {
		return n, err
	}
	if hasTrigs {
		if err := fireTriggersDirect(ctx, mgr, stmt.Table, triggerTimingAfter, triggerEventDelete, nil, n, collections.DocumentFormatJSON, qOpts, chunkSize); err != nil {
			return n, err
		}
	}
	return n, nil
}

func execDeleteCore(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *DeleteStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (int64, error) {
	unlock, err := acquireTableReadLock(ctx, mgr, stmt.Table)
	if err != nil {
		return 0, err
	}
	defer unlock()
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return 0, pErr
	} else if isPart {
		return execPartitionedDelete(ctx, mgr, partMeta, stmt, params, qOpts, chunkSize)
	}
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return 0, err
	}

	// Multi-table DELETE ... USING execution.
	if stmt.Using != nil {
		budget := newMemBudget(qOpts)
		joinRes, err := evalMultiDMLJoin(ctx, mgr, stmt.Table, stmt.Alias, stmt.Using, stmt.UsingJoins, stmt.Where, params, qOpts, budget, nil)
		if err != nil {
			return 0, err
		}
		ids := joinRes.matchedIDs
		if len(ids) == 0 {
			return 0, nil
		}
		var totalDeleted int64
		for start := 0; start < len(ids); start += chunkSize {
			if err := ctx.Err(); err != nil {
				return totalDeleted, err
			}
			end := start + chunkSize
			if end > len(ids) {
				end = len(ids)
			}
			n, err := col.DeleteBatch(ids[start:end])
			totalDeleted += int64(n)
			if err != nil {
				return totalDeleted, err
			}
		}
		return totalDeleted, nil
	}

	// Fast path: WHERE _id = ? or WHERE <pk_col> = ?
	if pointID, ok, err := extractPointIDPredicateForSchema(stmt.Where, params, col.Meta().Options.RowSchema, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias)); err != nil {
		return 0, err
	} else if ok {
		deleted, err := col.DeleteDocument(pointID)
		if err != nil {
			return 0, err
		}
		if deleted {
			return 1, nil
		}
		return 0, nil
	}

	ids, err := resolveMatchingIDs(ctx, col, mgr, stmt.Table, stmt.Alias, stmt.Where, params, qOpts)
	if err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}

	var totalDeleted int64
	for start := 0; start < len(ids); start += chunkSize {
		if err := ctx.Err(); err != nil {
			return totalDeleted, err
		}
		end := start + chunkSize
		if end > len(ids) {
			end = len(ids)
		}
		n, err := col.DeleteBatch(ids[start:end])
		totalDeleted += int64(n)
		if err != nil {
			return totalDeleted, err
		}
	}
	return totalDeleted, nil
}

// --- Internal DML Helpers ---

type updateOpKind uint8

const (
	updateOpSet updateOpKind = iota + 1
	updateOpInc
	updateOpUnset
)

type compiledUpdateOp struct {
	Path     string
	Kind     updateOpKind
	Val      query.Value
	Vec      []float32
	IsVec    bool
	DeltaI64 int64
	DeltaU64 uint64
	DeltaNeg bool
	DeltaF64 float64
	IsFloat  bool
	IsUint   bool
	RowCol   *collections.RowColumnDef
}

func compileUpdateOps(assignments []Assignment, params []ParamValue, schema *collections.RowSchema) ([]compiledUpdateOp, error) {
	return compileUpdateOpsWithMgr(context.Background(), assignments, params, schema, nil, "")
}

func compileUpdateOpsWithMgr(ctx context.Context, assignments []Assignment, params []ParamValue, schema *collections.RowSchema, mgr *collections.CollectionManager, table string) ([]compiledUpdateOp, error) {
	ops := make([]compiledUpdateOp, 0, len(assignments))
	for _, a := range assignments {
		if a.Column == "_id" {
			return nil, fmt.Errorf("%w: updating _id is not supported", ErrUnsupportedSQL)
		}
		var rowCol *collections.RowColumnDef
		if schema != nil {
			if dot := strings.IndexByte(a.Column, '.'); dot >= 0 {
				top := a.Column[:dot]
				sc, ok := rowSchemaColumnByName(schema, top)
				if !ok {
					return nil, fmt.Errorf("treedb/sql: unknown column %q for row_schema table", top)
				}
				if sc.PrimaryKey {
					return nil, fmt.Errorf("%w: updating PRIMARY KEY column %q is not supported", ErrUnsupportedSQL, top)
				}
				if sc.GeneratedExpr != "" {
					return nil, errGeneratedUpdateWrite(sc.Name)
				}
				if sc.Type != collections.RowColJSON || sc.ArrayElementType != "" {
					return nil, fmt.Errorf("treedb/sql: nested path %q only allowed on json columns", a.Column)
				}
			} else {
				sc, ok := rowSchemaColumnByName(schema, a.Column)
				if !ok {
					return nil, fmt.Errorf("treedb/sql: unknown column %q for row_schema table", a.Column)
				}
				if sc.GeneratedExpr != "" {
					if isDefaultKeywordExpr(a.Value) {
						continue
					}
					return nil, errGeneratedUpdateWrite(sc.Name)
				}
				scCopy := sc
				rowCol = &scCopy
			}
		}
		// Check for increment pattern: col = col + delta or col = col - delta.
		if bin, ok := a.Value.(*BinaryExpr); ok && (bin.Op == query.OpAdd || bin.Op == query.OpSub) {
			if id, ok := bin.Left.(*IdentExpr); ok && id.Path() == a.Column {
				dv, err := evalDMLExpr(bin.Right, params)
				if err != nil {
					return nil, err
				}
				sign := int64(1)
				if bin.Op == query.OpSub {
					sign = -1
				}
				switch dv.Kind {
				case query.KindInt64:
					if bin.Op == query.OpSub && dv.I64 == math.MinInt64 {
						return nil, fmt.Errorf("integer overflow negating subtraction delta for field %q", a.Column)
					}
					if rowCol != nil && rowCol.Type != collections.RowColInt64 && rowCol.Type != collections.RowColUint64 && rowCol.Type != collections.RowColFloat64 {
						return nil, fmt.Errorf("treedb/sql: numeric increment not allowed on %s column %q", rowCol.Type, rowCol.Name)
					}
					ops = append(ops, compiledUpdateOp{
						Path:     a.Column,
						Kind:     updateOpInc,
						DeltaI64: sign * dv.I64,
						RowCol:   rowCol,
					})
					continue
				case query.KindFloat64:
					if math.IsNaN(dv.F64) || math.IsInf(dv.F64, 0) {
						return nil, fmt.Errorf("treedb/sql: increment delta for %q must be finite", a.Column)
					}
					if rowCol != nil && rowCol.Type != collections.RowColFloat64 {
						return nil, fmt.Errorf("treedb/sql: float increment not allowed on %s column %q", rowCol.Type, rowCol.Name)
					}
					ops = append(ops, compiledUpdateOp{
						Path:     a.Column,
						Kind:     updateOpInc,
						DeltaF64: float64(sign) * dv.F64,
						IsFloat:  true,
						RowCol:   rowCol,
					})
					continue
				case query.KindUint64:
					if rowCol != nil && rowCol.Type == collections.RowColFloat64 {
						ops = append(ops, compiledUpdateOp{
							Path:     a.Column,
							Kind:     updateOpInc,
							DeltaF64: float64(sign) * float64(dv.U64),
							IsFloat:  true,
							RowCol:   rowCol,
						})
						continue
					}
					if rowCol != nil && rowCol.Type != collections.RowColInt64 && rowCol.Type != collections.RowColUint64 {
						return nil, fmt.Errorf("treedb/sql: numeric increment not allowed on %s column %q", rowCol.Type, rowCol.Name)
					}
					ops = append(ops, compiledUpdateOp{
						Path:     a.Column,
						Kind:     updateOpInc,
						DeltaU64: dv.U64,
						DeltaNeg: bin.Op == query.OpSub,
						IsUint:   true,
						RowCol:   rowCol,
					})
					continue
				default:
					return nil, fmt.Errorf("%w: increment delta for %q must be numeric", ErrSyntax, a.Column)
				}
			}
		}

		op := compiledUpdateOp{
			Path:   a.Column,
			Kind:   updateOpSet,
			RowCol: rowCol,
		}
		if pe, ok := a.Value.(*ParamExpr); ok {
			if pe.Index < 0 || pe.Index >= len(params) {
				return nil, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, pe.Index+1)
			}
			if params[pe.Index].IsVec {
				if rowCol != nil && rowCol.Type != collections.RowColFloat32Vector {
					return nil, fmt.Errorf("treedb/sql: vector parameter cannot be assigned to %s column %q", rowCol.Type, rowCol.Name)
				}
				if params[pe.Index].Vec == nil {
					op.Val = query.NullValue()
				} else {
					op.IsVec = true
					op.Vec = params[pe.Index].Vec
					v, err := evalDMLExpr(a.Value, params)
					if err != nil {
						return nil, err
					}
					op.Val = v
				}
			} else {
				op.Val = params[pe.Index].Val
			}
		} else if isDefaultKeywordExpr(a.Value) {
			op.Val = query.NullValue()
		} else {
			v, err := evalDMLExprWithMgr(a.Value, params, mgr)
			if err != nil {
				return nil, err
			}
			op.Val = v
		}
		ops = append(ops, op)
	}
	if err := validateUpdateOpsEnumColumns(ctx, mgr, table, ops); err != nil {
		return nil, err
	}
	for _, op := range ops {
		if op.Kind == updateOpSet && op.RowCol != nil {
			if _, err := buildTemplateV1PatchForRowColumn(op); err != nil {
				return nil, err
			}
		}
	}
	return ops, nil
}

func buildTemplateV1PatchForRowColumn(op compiledUpdateOp) (collections.TemplateV1FieldPatch, error) {
	col := *op.RowCol
	if op.IsVec {
		if col.Type != collections.RowColFloat32Vector {
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: vector parameter cannot be assigned to %s column %q", col.Type, col.Name)
		}
		if op.Vec == nil {
			if !col.Nullable {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q is NOT NULL", col.Name)
			}
			return collections.PatchSetNull(op.Path), nil
		}
		if len(op.Vec) == 0 {
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float32_vector cannot be empty", col.Name)
		}
		for i, elem := range op.Vec {
			f := float64(elem)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float32_vector[%d] must be finite", col.Name, i)
			}
		}
		return collections.PatchSetFloat32Vector(op.Path, append([]float32(nil), op.Vec...)), nil
	}
	if op.Val.IsNullOrMissing() {
		if !col.Nullable {
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q is NOT NULL", col.Name)
		}
		return collections.PatchSetNull(op.Path), nil
	}
	switch col.Type {
	case collections.RowColInt64:
		if op.Val.Kind != query.KindInt64 {
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires int64", col.Name)
		}
		return collections.PatchSetInt64(op.Path, op.Val.I64), nil
	case collections.RowColUint64:
		switch op.Val.Kind {
		case query.KindUint64:
			return collections.PatchSetUint64(op.Path, op.Val.U64), nil
		case query.KindInt64:
			if op.Val.I64 < 0 {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires non-negative uint64", col.Name)
			}
			return collections.PatchSetUint64(op.Path, uint64(op.Val.I64)), nil
		default:
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires uint64", col.Name)
		}
	case collections.RowColFloat64:
		switch op.Val.Kind {
		case query.KindFloat64:
			if math.IsNaN(op.Val.F64) || math.IsInf(op.Val.F64, 0) {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float64 must be finite", col.Name)
			}
			return collections.PatchSetFloat64(op.Path, op.Val.F64), nil
		case query.KindInt64:
			return collections.PatchSetFloat64(op.Path, float64(op.Val.I64)), nil
		case query.KindUint64:
			return collections.PatchSetFloat64(op.Path, float64(op.Val.U64)), nil
		default:
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires float64", col.Name)
		}
	case collections.RowColBool:
		if op.Val.Kind != query.KindBool {
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires bool", col.Name)
		}
		return collections.PatchSetBool(op.Path, op.Val.Bool), nil
	case collections.RowColString:
		if op.Val.Kind != query.KindString {
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires string", col.Name)
		}
		return collections.PatchSetString(op.Path, op.Val.AsString()), nil
	case collections.RowColBytes:
		switch op.Val.Kind {
		case query.KindBytes:
			return collections.PatchSetBytes(op.Path, append([]byte(nil), op.Val.Bytes...)), nil
		case query.KindString:
			decoded, err := base64.StdEncoding.DecodeString(op.Val.AsString())
			if err != nil {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires bytes or valid base64 string: %w", col.Name, err)
			}
			return collections.PatchSetBytes(op.Path, decoded), nil
		default:
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires bytes", col.Name)
		}
	case collections.RowColJSON:
		if col.ArrayElementType != "" {
			rv, err := evalArrayColRowValue(op.Val, col)
			if err != nil {
				return collections.TemplateV1FieldPatch{}, err
			}
			if rv.IsNull {
				return collections.PatchSetNull(op.Path), nil
			}
			return collections.PatchSetRawJSON(op.Path, rv.Bytes), nil
		}
		switch op.Val.Kind {
		case query.KindString, query.KindBytes:
			trimmed := bytes.TrimSpace(op.Val.Bytes)
			if len(trimmed) == 0 || !json.Valid(trimmed) {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires valid JSON", col.Name)
			}
			if bytes.Equal(trimmed, []byte("null")) {
				if !col.Nullable {
					return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q is NOT NULL", col.Name)
				}
				return collections.PatchSetNull(op.Path), nil
			}
			return collections.PatchSetRawJSON(op.Path, append([]byte(nil), trimmed...)), nil
		default:
			sanitized, _ := sanitizeForJSON(queryValueToGo(op.Val))
			raw, err := json.Marshal(sanitized)
			if err != nil {
				return collections.TemplateV1FieldPatch{}, err
			}
			return collections.PatchSetRawJSON(op.Path, raw), nil
		}
	case collections.RowColFloat32Vector:
		switch op.Val.Kind {
		case query.KindArray:
			if len(op.Val.Elems) == 0 {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float32_vector cannot be empty", col.Name)
			}
			vec := make([]float32, len(op.Val.Elems))
			for i, e := range op.Val.Elems {
				f, ok := e.AsFloat64()
				if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
					return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires finite numeric float32 vector elements", col.Name)
				}
				vec[i] = float32(f)
			}
			return collections.PatchSetFloat32Vector(op.Path, vec), nil
		case query.KindString, query.KindBytes:
			vec, err := parseFloat32VectorJSON(string(op.Val.Bytes))
			if err != nil {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires float32 vector: %w", col.Name, err)
			}
			if len(vec) == 0 {
				return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float32_vector cannot be empty", col.Name)
			}
			for i, elem := range vec {
				f := float64(elem)
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q float32_vector[%d] must be finite", col.Name, i)
				}
			}
			return collections.PatchSetFloat32Vector(op.Path, vec), nil
		default:
			return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: column %q requires float32 vector", col.Name)
		}
	default:
		return collections.TemplateV1FieldPatch{}, fmt.Errorf("treedb/sql: unsupported row_schema type %q for column %q", col.Type, col.Name)
	}
}

func buildTemplateV1Patches(ops []compiledUpdateOp) ([]collections.TemplateV1FieldPatch, error) {
	patches := make([]collections.TemplateV1FieldPatch, 0, len(ops))
	for _, op := range ops {
		switch op.Kind {
		case updateOpInc:
			if op.IsFloat {
				patches = append(patches, collections.PatchIncFloat64(op.Path, op.DeltaF64))
			} else {
				patches = append(patches, collections.PatchIncInt64(op.Path, op.DeltaI64))
			}
		case updateOpUnset:
			patches = append(patches, collections.PatchUnset(op.Path))
		case updateOpSet:
			if op.RowCol != nil {
				p, err := buildTemplateV1PatchForRowColumn(op)
				if err != nil {
					return nil, err
				}
				patches = append(patches, p)
				continue
			}
			if op.IsVec {
				if op.Vec == nil {
					patches = append(patches, collections.PatchSetNull(op.Path))
				} else if len(op.Vec) > 0 {
					patches = append(patches, collections.PatchSetFloat32Vector(op.Path, append([]float32(nil), op.Vec...)))
				} else {
					patches = append(patches, collections.PatchSetRawJSON(op.Path, []byte("[]")))
				}
				continue
			}
			switch op.Val.Kind {
			case query.KindNull, query.KindMissing:
				patches = append(patches, collections.PatchSetNull(op.Path))
			case query.KindBool:
				patches = append(patches, collections.PatchSetBool(op.Path, op.Val.Bool))
			case query.KindInt64:
				patches = append(patches, collections.PatchSetInt64(op.Path, op.Val.I64))
			case query.KindUint64:
				patches = append(patches, collections.PatchSetUint64(op.Path, op.Val.U64))
			case query.KindFloat64:
				patches = append(patches, collections.PatchSetFloat64(op.Path, op.Val.F64))
			case query.KindString:
				patches = append(patches, collections.PatchSetString(op.Path, op.Val.AsString()))
			case query.KindBytes:
				patches = append(patches, collections.PatchSetBytes(op.Path, append([]byte(nil), op.Val.Bytes...)))
			default:
				raw, err := json.Marshal(queryValueToGo(op.Val))
				if err != nil {
					return nil, err
				}
				patches = append(patches, collections.PatchSetRawJSON(op.Path, raw))
			}
		}
	}
	return patches, nil
}

func canUseBSONSet(ops []compiledUpdateOp) bool {
	for _, op := range ops {
		if op.Kind != updateOpSet {
			return false
		}
		if strings.Contains(op.Path, ".") {
			return false
		}
	}
	return len(ops) > 0
}

func buildBSONSetFields(ops []compiledUpdateOp) ([]collections.BSONSetField, error) {
	fields := make([]collections.BSONSetField, len(ops))
	for i, op := range ops {
		if op.Val.IsNullOrMissing() {
			fields[i] = collections.BSONSetField{
				Key:   op.Path,
				Value: bson.RawValue{Type: bson.TypeNull},
			}
			continue
		}
		t, raw, err := bson.MarshalValue(sanitizeForBSON(queryValueToGo(op.Val)))
		if err != nil {
			return nil, err
		}
		fields[i] = collections.BSONSetField{
			Key:   op.Path,
			Value: bson.RawValue{Type: t, Value: raw},
		}
	}
	return fields, nil
}

func applyUpdateSingle(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	format collections.DocumentFormat,
	id []byte,
	ops []compiledUpdateOp,
) (int64, UpdateStats, error) {
	var stats UpdateStats
	switch format {
	case collections.DocumentFormatTemplateV1:
		if col != nil && rowSchemaHasGeneratedCols(col.Meta().Options.RowSchema) {
			return applyUpdateSingleWithGeneratedCols(ctx, mgr, col, format, id, ops)
		}
		if hasIncOp(ops) {
			filteredOps, found, err := filterTemplateV1IncOpsForDoc(col, id, ops)
			if err != nil {
				return 0, stats, err
			}
			if !found {
				return 0, stats, nil
			}
			if len(filteredOps) == 0 {
				// All ops were increments on NULL/missing fields; SQL NULL + delta = NULL.
				return 1, stats, nil
			}
			ops = filteredOps
		}
		patches, err := buildTemplateV1Patches(ops)
		if err != nil {
			return 0, stats, err
		}
		matched, _, pstats, err := col.UpdateTemplateV1Patch(id, patches)
		stats.TemplateV1PatchStats = pstats
		if err != nil {
			return 0, stats, err
		}
		if matched {
			return 1, stats, nil
		}
		return 0, stats, nil

	case collections.DocumentFormatBSON:
		if canUseBSONSet(ops) {
			fields, err := buildBSONSetFields(ops)
			if err != nil {
				return 0, stats, err
			}
			matched, _, err := col.UpdateBSONSet(id, fields)
			if err != nil {
				return 0, stats, err
			}
			stats.BSONSetUsed++
			if matched {
				return 1, stats, nil
			}
			return 0, stats, nil
		}
		matched, _, err := col.Update(id, func(current []byte) ([]byte, bool, error) {
			return patchBSONDocument(current, ops)
		})
		if err != nil {
			return 0, stats, err
		}
		if matched {
			return 1, stats, nil
		}
		return 0, stats, nil

	default:
		matched, _, err := col.Update(id, func(current []byte) ([]byte, bool, error) {
			return patchJSONDocument(current, ops)
		})
		if err != nil {
			return 0, stats, err
		}
		stats.JSONPatchUsed++
		if matched {
			return 1, stats, nil
		}
		return 0, stats, nil
	}
}

func applyUpdateChunk(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	format collections.DocumentFormat,
	ids [][]byte,
	ops []compiledUpdateOp,
) (int64, UpdateStats, error) {
	var stats UpdateStats
	switch format {
	case collections.DocumentFormatTemplateV1:
		if col != nil && rowSchemaHasGeneratedCols(col.Meta().Options.RowSchema) {
			return applyUpdateChunkWithGeneratedCols(ctx, mgr, col, format, ids, ops)
		}
		var items []collections.TemplateV1PatchBatchItem
		var noopMatched int64
		if hasIncOp(ops) {
			items = make([]collections.TemplateV1PatchBatchItem, 0, len(ids))
			for _, id := range ids {
				filteredOps, found, err := filterTemplateV1IncOpsForDoc(col, id, ops)
				if err != nil {
					return 0, stats, err
				}
				if !found {
					continue
				}
				if len(filteredOps) == 0 {
					noopMatched++
					continue
				}
				patches, err := buildTemplateV1Patches(filteredOps)
				if err != nil {
					return 0, stats, err
				}
				items = append(items, collections.TemplateV1PatchBatchItem{
					DocumentID: id,
					Patches:    patches,
				})
			}
		} else {
			patches, err := buildTemplateV1Patches(ops)
			if err != nil {
				return 0, stats, err
			}
			items = make([]collections.TemplateV1PatchBatchItem, len(ids))
			for i, id := range ids {
				items[i] = collections.TemplateV1PatchBatchItem{
					DocumentID: id,
					Patches:    patches,
				}
			}
		}
		if len(items) == 0 {
			return noopMatched, stats, nil
		}
		results, pstats, err := col.UpdateTemplateV1PatchBatch(items)
		stats.TemplateV1PatchStats = pstats
		if err != nil {
			return 0, stats, err
		}
		matched := noopMatched
		for _, r := range results {
			if r.Matched {
				matched++
			}
		}
		return matched, stats, nil

	case collections.DocumentFormatBSON:
		if canUseBSONSet(ops) {
			fields, err := buildBSONSetFields(ops)
			if err != nil {
				return 0, stats, err
			}
			bItems := make([]collections.BSONSetUpdateBatchItem, len(ids))
			for i, id := range ids {
				bItems[i] = collections.BSONSetUpdateBatchItem{
					DocumentID: id,
					Fields:     fields,
				}
			}
			results, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(bItems)
			if err != nil {
				return 0, stats, err
			}
			if batched {
				stats.BSONSetUsed += int64(len(ids))
				var matched int64
				for _, r := range results {
					if r.Matched {
						matched++
					}
				}
				return matched, stats, nil
			}
			var matched int64
			for _, id := range ids {
				m, _, err := col.UpdateBSONSet(id, fields)
				if err != nil {
					return matched, stats, err
				}
				stats.BSONSetUsed++
				if m {
					matched++
				}
			}
			return matched, stats, nil
		}
		items := make([]collections.UpdateBatchItem, len(ids))
		for i, id := range ids {
			items[i] = collections.UpdateBatchItem{
				DocumentID: id,
				Update: func(current []byte) ([]byte, bool, error) {
					return patchBSONDocument(current, ops)
				},
			}
		}
		results, err := col.UpdateBatch(items)
		if err != nil {
			return 0, stats, err
		}
		var matched int64
		for _, r := range results {
			if r.Matched {
				matched++
			}
		}
		return matched, stats, nil

	default:
		items := make([]collections.UpdateBatchItem, len(ids))
		for i, id := range ids {
			items[i] = collections.UpdateBatchItem{
				DocumentID: id,
				Update: func(current []byte) ([]byte, bool, error) {
					return patchJSONDocument(current, ops)
				},
			}
		}
		results, err := col.UpdateBatch(items)
		if err != nil {
			return 0, stats, err
		}
		stats.JSONPatchUsed += int64(len(ids))
		var matched int64
		for _, r := range results {
			if r.Matched {
				matched++
			}
		}
		return matched, stats, nil
	}
}

func patchJSONDocument(current []byte, ops []compiledUpdateOp) ([]byte, bool, error) {
	dec := json.NewDecoder(bytes.NewReader(current))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, false, err
	}
	if m == nil {
		m = make(map[string]any)
	}
	if err := applyOpsToMap(m, ops); err != nil {
		return nil, false, err
	}
	out, err := json.Marshal(m)
	if err != nil {
		return nil, false, err
	}
	return out, !bytes.Equal(current, out), nil
}

func unmarshalBSONToMap(raw []byte) (map[string]any, error) {
	var m map[string]any
	if err := bson.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	if m == nil {
		return make(map[string]any), nil
	}
	normalizeBSONMapInPlace(m)
	return m, nil
}

func normalizeBSONMapInPlace(m map[string]any) {
	for k, v := range m {
		m[k] = normalizeBSONValue(v)
	}
}

func normalizeBSONValue(v any) any {
	switch x := v.(type) {
	case bson.D:
		out := make(map[string]any, len(x))
		for _, elem := range x {
			out[elem.Key] = normalizeBSONValue(elem.Value)
		}
		return out
	case bson.M:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeBSONValue(val)
		}
		return out
	case map[string]any:
		normalizeBSONMapInPlace(x)
		return x
	case bson.A:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = normalizeBSONValue(elem)
		}
		return out
	case []any:
		for i, elem := range x {
			x[i] = normalizeBSONValue(elem)
		}
		return x
	default:
		return v
	}
}

func patchBSONDocument(current []byte, ops []compiledUpdateOp) ([]byte, bool, error) {
	m, err := unmarshalBSONToMap(current)
	if err != nil {
		return nil, false, err
	}
	if err := applyOpsToMap(m, ops); err != nil {
		return nil, false, err
	}
	out, err := bson.Marshal(sanitizeForBSON(m))
	if err != nil {
		return nil, false, err
	}
	return out, !bytes.Equal(current, out), nil
}

func opFloatDelta(op compiledUpdateOp) float64 {
	if op.IsFloat {
		return op.DeltaF64
	}
	if op.IsUint {
		if op.DeltaNeg {
			return -float64(op.DeltaU64)
		}
		return float64(op.DeltaU64)
	}
	return float64(op.DeltaI64)
}

func applyExactSignedMagInc(curNeg bool, curMag uint64, op compiledUpdateOp) (query.Value, error) {
	deltaNeg := op.DeltaNeg
	deltaMag := op.DeltaU64
	if !op.IsUint {
		if op.DeltaI64 < 0 {
			deltaNeg = true
			deltaMag = uint64(-(op.DeltaI64 + 1)) + 1
		} else {
			deltaNeg = false
			deltaMag = uint64(op.DeltaI64)
		}
	}
	const minInt64Mag = uint64(1) << 63
	if curNeg == deltaNeg {
		sum, carry := bits.Add64(curMag, deltaMag, 0)
		if carry != 0 {
			return query.Value{}, fmt.Errorf("integer overflow incrementing field %q", op.Path)
		}
		if curNeg {
			if sum == minInt64Mag {
				return query.Int64Value(math.MinInt64), nil
			}
			if sum < minInt64Mag {
				return query.Int64Value(-int64(sum)), nil
			}
			return query.Value{}, fmt.Errorf("integer overflow incrementing field %q", op.Path)
		}
		if sum <= math.MaxInt64 {
			return query.Int64Value(int64(sum)), nil
		}
		return query.Uint64Value(sum), nil
	}
	if curMag >= deltaMag {
		diff := curMag - deltaMag
		if curNeg && diff > 0 {
			if diff == minInt64Mag {
				return query.Int64Value(math.MinInt64), nil
			}
			if diff < minInt64Mag {
				return query.Int64Value(-int64(diff)), nil
			}
			return query.Value{}, fmt.Errorf("integer overflow incrementing field %q", op.Path)
		}
		if diff <= math.MaxInt64 {
			return query.Int64Value(int64(diff)), nil
		}
		return query.Uint64Value(diff), nil
	}
	diff := deltaMag - curMag
	if deltaNeg {
		if diff == minInt64Mag {
			return query.Int64Value(math.MinInt64), nil
		}
		if diff < minInt64Mag {
			return query.Int64Value(-int64(diff)), nil
		}
		return query.Value{}, fmt.Errorf("integer overflow incrementing field %q", op.Path)
	}
	if diff <= math.MaxInt64 {
		return query.Int64Value(int64(diff)), nil
	}
	return query.Uint64Value(diff), nil
}

func applyInt64Inc(cv int64, op compiledUpdateOp) (any, error) {
	if op.IsFloat {
		return float64(cv) + op.DeltaF64, nil
	}
	if !op.IsUint {
		return checkedAddInt64(cv, op.DeltaI64, op.Path)
	}
	curNeg := cv < 0
	var curMag uint64
	if curNeg {
		curMag = uint64(-(cv + 1)) + 1
	} else {
		curMag = uint64(cv)
	}
	v, err := applyExactSignedMagInc(curNeg, curMag, op)
	if err != nil {
		return nil, err
	}
	return queryValueToGo(v), nil
}

func applyUint64Inc(u uint64, op compiledUpdateOp) (any, error) {
	if op.IsFloat {
		return float64(u) + op.DeltaF64, nil
	}
	if op.IsUint {
		v, err := applyExactSignedMagInc(false, u, op)
		if err != nil {
			return nil, err
		}
		return queryValueToGo(v), nil
	}
	if op.DeltaI64 >= 0 {
		d := uint64(op.DeltaI64)
		if u <= math.MaxUint64-d {
			return u + d, nil
		}
		return float64(u) + float64(op.DeltaI64), nil
	}
	mag := uint64(-(op.DeltaI64 + 1)) + 1
	if u >= mag {
		return u - mag, nil
	}
	return int64(u) + op.DeltaI64, nil
}

func applyOpsToMap(m map[string]any, ops []compiledUpdateOp) error {
	for _, op := range ops {
		switch op.Kind {
		case updateOpSet:
			val := queryValueToGo(op.Val)
			if op.IsVec {
				val = op.Vec
			}
			if op.RowCol != nil && !op.Val.IsNullOrMissing() {
				switch op.RowCol.Type {
				case collections.RowColJSON:
					if op.RowCol.ArrayElementType != "" {
						rv, err := evalArrayColRowValue(op.Val, *op.RowCol)
						if err != nil {
							return err
						}
						if rv.IsNull {
							val = nil
						} else {
							var parsed any
							dec := json.NewDecoder(bytes.NewReader(rv.Bytes))
							dec.UseNumber()
							if err := dec.Decode(&parsed); err != nil {
								return fmt.Errorf("treedb/sql: invalid array value for column %q: %w", op.RowCol.Name, err)
							}
							val = parsed
						}
					} else if op.Val.Kind == query.KindString || op.Val.Kind == query.KindBytes {
						var parsed any
						dec := json.NewDecoder(bytes.NewReader(op.Val.Bytes))
						dec.UseNumber()
						if err := dec.Decode(&parsed); err != nil {
							return fmt.Errorf("treedb/sql: invalid JSON for column %q: %w", op.RowCol.Name, err)
						}
						val = parsed
					}
				case collections.RowColFloat32Vector:
					if !op.IsVec && (op.Val.Kind == query.KindString || op.Val.Kind == query.KindBytes) {
						var vec []float32
						if err := json.Unmarshal(op.Val.Bytes, &vec); err != nil {
							return fmt.Errorf("treedb/sql: invalid VECTOR for column %q: %w", op.RowCol.Name, err)
						}
						val = vec
					}
				case collections.RowColFloat64:
					switch op.Val.Kind {
					case query.KindInt64:
						val = float64(op.Val.I64)
					case query.KindUint64:
						val = float64(op.Val.U64)
					}
				}
			}
			setNestedMap(m, op.Path, val)
		case updateOpUnset:
			deleteNestedMap(m, op.Path)
		case updateOpInc:
			cur, exists := getNestedMap(m, op.Path)
			if !exists || cur == nil {
				// SQL arithmetic: NULL + delta remains NULL (missing stays unchanged).
				continue
			}
			if op.RowCol != nil && op.RowCol.Type == collections.RowColFloat64 {
				var base float64
				switch cv := cur.(type) {
				case float64:
					base = cv
				case int64:
					base = float64(cv)
				case int32:
					base = float64(cv)
				case uint64:
					base = float64(cv)
				case json.Number:
					f, err := cv.Float64()
					if err != nil {
						return fmt.Errorf("treedb/sql: cannot increment non-numeric float field %q: %w", op.Path, err)
					}
					base = f
				default:
					return fmt.Errorf("treedb/sql: cannot increment non-numeric float field %q (%T)", op.Path, cur)
				}
				setNestedMap(m, op.Path, base+opFloatDelta(op))
				continue
			}
			switch cv := cur.(type) {
			case int64:
				next, err := applyInt64Inc(cv, op)
				if err != nil {
					return err
				}
				setNestedMap(m, op.Path, next)
			case int32:
				next, err := applyInt64Inc(int64(cv), op)
				if err != nil {
					return err
				}
				setNestedMap(m, op.Path, next)
			case float64:
				setNestedMap(m, op.Path, cv+opFloatDelta(op))
			case uint64:
				next, err := applyUint64Inc(cv, op)
				if err != nil {
					return err
				}
				setNestedMap(m, op.Path, next)
			case bson.Decimal128:
				decStr := cv.String()
				if !op.IsFloat {
					if u, err := strconv.ParseUint(decStr, 10, 64); err == nil {
						next, err := applyUint64Inc(u, op)
						if err != nil {
							return err
						}
						setNestedMap(m, op.Path, next)
						continue
					}
				}
				f, err := strconv.ParseFloat(decStr, 64)
				if err != nil {
					return fmt.Errorf("non-numeric field %q (%T) for increment", op.Path, cur)
				}
				setNestedMap(m, op.Path, f+opFloatDelta(op))
			case json.Number:
				if !op.IsFloat {
					if i, err := cv.Int64(); err == nil {
						next, err := applyInt64Inc(i, op)
						if err != nil {
							return err
						}
						setNestedMap(m, op.Path, next)
						continue
					}
					if u, err := strconv.ParseUint(cv.String(), 10, 64); err == nil {
						next, err := applyUint64Inc(u, op)
						if err != nil {
							return err
						}
						setNestedMap(m, op.Path, next)
						continue
					}
				}
				f, err := cv.Float64()
				if err != nil {
					return fmt.Errorf("non-numeric field %q for increment", op.Path)
				}
				setNestedMap(m, op.Path, f+opFloatDelta(op))
			default:
				return fmt.Errorf("non-numeric field %q (%T) for increment", op.Path, cur)
			}
		}
	}
	return nil
}

func extractPointIDPredicate(where Expr, params []ParamValue) ([]byte, bool, error) {
	return extractPointIDPredicateForSchema(where, params, nil, "", "")
}

func extractPointIDPredicateForSchema(
	where Expr,
	params []ParamValue,
	schema *collections.RowSchema,
	tableName string,
	tableAlias string,
) ([]byte, bool, error) {
	bin, ok := where.(*BinaryExpr)
	if !ok || bin.Op != query.OpEq {
		return nil, false, nil
	}
	pkCol, hasPK := rowSchemaPrimaryKeyColumn(schema)
	var (
		valExpr Expr
		isPK    bool
	)
	if id, ok := bin.Left.(*IdentExpr); ok {
		if identMatchesColumn(id, "_id", tableName, tableAlias) {
			valExpr = bin.Right
		} else if hasPK && identMatchesColumn(id, pkCol.Name, tableName, tableAlias) {
			valExpr = bin.Right
			isPK = true
		} else {
			return nil, false, nil
		}
	} else if id, ok := bin.Right.(*IdentExpr); ok {
		if identMatchesColumn(id, "_id", tableName, tableAlias) {
			valExpr = bin.Left
		} else if hasPK && identMatchesColumn(id, pkCol.Name, tableName, tableAlias) {
			valExpr = bin.Left
			isPK = true
		} else {
			return nil, false, nil
		}
	} else {
		return nil, false, nil
	}
	switch ve := valExpr.(type) {
	case *LiteralExpr:
	case *ParamExpr:
		if ve.Index >= 0 && ve.Index < len(params) && params[ve.Index].IsVec {
			return nil, false, nil
		}
	default:
		return nil, false, nil
	}
	v, err := evalDMLExpr(valExpr, params)
	if err != nil {
		return nil, false, err
	}
	if isPK {
		encoded, ok := encodePKQueryValueForSeek(pkCol, v)
		if !ok {
			return nil, false, nil
		}
		return encoded, true, nil
	}
	if v.Kind != query.KindString {
		// Only string values match string-typed _id metadata in query evaluation.
		return nil, false, nil
	}
	return append([]byte(nil), v.Bytes...), true, nil
}

func resolveMatchingIDs(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	table string,
	alias string,
	where Expr,
	params []ParamValue,
	qOpts query.QueryOptions,
) ([][]byte, error) {
	sel := &SelectStmt{
		Select: []SelectItem{{Expr: &IdentExpr{Parts: []string{"_id"}}}},
		From:   TableRef{Name: table, Alias: dmlTargetAlias(table, alias)},
		Where:  where,
	}
	cs, err := compileSelectWithContext(ctx, col, mgr, sel, params, qOpts, DatabaseNameFromContext(ctx))
	if err != nil {
		return nil, err
	}
	switch cs.Plan.Explain().Route {
	case query.RouteTextBM25F, query.RouteVectorFilteredANN, query.RouteHybridRRF:
		return nil, fmt.Errorf("%w: ranked search predicates (MATCH/VECTOR_DISTANCE) are not supported in UPDATE/DELETE WHERE", ErrUnsupportedSQL)
	}
	res, err := cs.Plan.Execute(ctx)
	if err != nil {
		return nil, err
	}
	ids := make([][]byte, 0, len(res.Rows))
	for _, r := range res.Rows {
		var id []byte
		if len(r.ID) > 0 {
			id = append([]byte(nil), r.ID...)
		} else if len(r.Values) > 0 && (r.Values[0].Kind == query.KindString || r.Values[0].Kind == query.KindBytes) {
			id = append([]byte(nil), r.Values[0].Bytes...)
		}
		if len(id) > 0 {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func evalDMLExpr(e Expr, params []ParamValue) (query.Value, error) {
	return evalDMLExprWithMgr(e, params, nil)
}

func evalDMLExprWithMgr(e Expr, params []ParamValue, mgr *collections.CollectionManager) (query.Value, error) {
	switch n := e.(type) {
	case *LiteralExpr:
		return n.Val, nil
	case *ParamExpr:
		if n.Index < 0 || n.Index >= len(params) {
			return query.Value{}, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, n.Index+1)
		}
		if params[n.Index].IsVec {
			if params[n.Index].Vec == nil {
				return query.NullValue(), nil
			}
			vec := params[n.Index].Vec
			elems := make([]query.Value, len(vec))
			for i, f := range vec {
				elems[i] = query.Float64Value(float64(f))
			}
			return query.ArrayValue(elems), nil
		}
		return params[n.Index].Val, nil
	case *UnaryExpr:
		v, err := evalDMLExprWithMgr(n.Child, params, mgr)
		if err != nil {
			return query.Value{}, err
		}
		return evalStaticUnaryValue(n.Op, v)
	case *CastExpr:
		v, err := evalDMLExprWithMgr(n.Expr, params, mgr)
		if err != nil {
			return query.Value{}, err
		}
		return evalSQLCastExprValueWithMgr(n.Expr, v, n.TargetType, mgr)
	case *ArrayExpr:
		vals := make([]query.Value, len(n.Elements))
		for i, elem := range n.Elements {
			v, err := evalDMLExprWithMgr(elem, params, mgr)
			if err != nil {
				return query.Value{}, err
			}
			if v.Kind == query.KindMissing {
				v = query.NullValue()
			}
			vals[i] = v
		}
		return query.ArrayValue(vals), nil
	case *SubscriptExpr:
		arr, err := evalDMLExprWithMgr(n.Target, params, mgr)
		if err != nil {
			return query.Value{}, err
		}
		idx, err := evalDMLExprWithMgr(n.Index, params, mgr)
		if err != nil {
			return query.Value{}, err
		}
		return query.EvalArraySubscript(arr, idx)
	case *BinaryExpr, *CaseExpr, *FuncExpr, *InExpr, *BetweenExpr, *LikeExpr:
		if exprHasIdentOrSubquery(e) {
			return query.Value{}, fmt.Errorf("%w: unsupported DML value expression %T", ErrUnsupportedSQL, e)
		}
		ce, err := compileMemExpr(e, &memTable{}, params)
		if err != nil {
			return query.Value{}, err
		}
		return ce.eval(nil)
	default:
		return query.Value{}, fmt.Errorf("%w: unsupported DML value expression %T", ErrUnsupportedSQL, e)
	}
}

func queryValueToIDBytes(v query.Value) ([]byte, error) {
	switch v.Kind {
	case query.KindString, query.KindBytes:
		return append([]byte(nil), v.Bytes...), nil
	case query.KindInt64:
		return []byte(fmt.Sprintf("%d", v.I64)), nil
	case query.KindUint64:
		return []byte(fmt.Sprintf("%d", v.U64)), nil
	default:
		return nil, fmt.Errorf("%w: _id must be string, bytes, or integer", ErrSyntax)
	}
}

func queryValueToGo(v query.Value) any {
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
		data := []byte{}
		if len(v.Bytes) > 0 {
			data = append([]byte(nil), v.Bytes...)
		}
		if v.I64 != 0 {
			return bson.Binary{Subtype: byte(v.I64), Data: data}
		}
		return data
	case query.KindDateTime:
		return time.UnixMilli(v.I64).UTC()
	case query.KindObjectID:
		if len(v.Bytes) == 12 {
			var oid bson.ObjectID
			copy(oid[:], v.Bytes)
			return oid
		}
		return append([]byte(nil), v.Bytes...)
	case query.KindArray:
		out := make([]any, len(v.Elems))
		for i, e := range v.Elems {
			out[i] = queryValueToGo(e)
		}
		return out
	case query.KindObject:
		out := make(map[string]any, len(v.Elems)/2)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			out[v.Elems[i].AsString()] = queryValueToGo(v.Elems[i+1])
		}
		return out
	default:
		return nil
	}
}

func encodeRawDocForFormat(raw []byte, format collections.DocumentFormat, id []byte) ([]byte, error) {
	switch format {
	case collections.DocumentFormatBSON:
		isValidBSON := len(raw) >= 5 && raw[len(raw)-1] == 0 && int(binary.LittleEndian.Uint32(raw[:4])) == len(raw) && bson.Raw(raw).Validate() == nil
		trimmed := bytes.TrimSpace(raw)
		if !isValidBSON && len(trimmed) > 0 && trimmed[0] == '{' {
			dec := json.NewDecoder(bytes.NewReader(trimmed))
			dec.UseNumber()
			var m map[string]any
			if err := dec.Decode(&m); err != nil {
				return nil, err
			}
			var trailing any
			if err := dec.Decode(&trailing); err != io.EOF {
				return nil, fmt.Errorf("%w: trailing data after JSON document", ErrSyntax)
			}
			if m == nil {
				m = make(map[string]any)
			}
			converted, err := convertJSONNumbersForBSON(m)
			if err != nil {
				return nil, err
			}
			m = converted.(map[string]any)
			if len(id) > 0 {
				if _, exists := m["_id"]; !exists {
					m["_id"] = string(id)
				}
			}
			return bson.Marshal(m)
		}
		if len(id) > 0 && len(raw) > 0 {
			m, err := unmarshalBSONToMap(raw)
			if err != nil {
				return nil, err
			}
			if _, exists := m["_id"]; !exists {
				m["_id"] = string(id)
				return bson.Marshal(m)
			}
		}
		return raw, nil
	default:
		// Both JSON and template-v1 (encoded in caller) start from JSON bytes.
		return raw, nil
	}
}

func sanitizeForBSON(v any) any {
	switch x := v.(type) {
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x)
		}
		if d, err := bson.ParseDecimal128(strconv.FormatUint(x, 10)); err == nil {
			return d
		}
		return float64(x)
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = sanitizeForBSON(elem)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = sanitizeForBSON(val)
		}
		return out
	default:
		return v
	}
}

func sanitizeForJSON(v any) (any, bool) {
	switch x := v.(type) {
	case bson.Binary:
		return x.Data, true
	case map[string]any:
		var out map[string]any
		for k, val := range x {
			sv, changed := sanitizeForJSON(val)
			if out != nil {
				out[k] = sv
			} else if changed {
				out = make(map[string]any, len(x))
				for k2, v2 := range x {
					out[k2] = v2
				}
				out[k] = sv
			}
		}
		if out != nil {
			return out, true
		}
		return x, false
	case []any:
		var out []any
		for i, elem := range x {
			se, changed := sanitizeForJSON(elem)
			if out != nil {
				out[i] = se
			} else if changed {
				out = make([]any, len(x))
				copy(out[:i], x[:i])
				out[i] = se
			}
		}
		if out != nil {
			return out, true
		}
		return x, false
	default:
		return v, false
	}
}

func encodeMapForFormat(m map[string]any, format collections.DocumentFormat) ([]byte, error) {
	if format == collections.DocumentFormatBSON {
		return bson.Marshal(sanitizeForBSON(m))
	}
	sanitized, _ := sanitizeForJSON(m)
	return json.Marshal(sanitized)
}

func openOrAutoCreateCollection(mgr *collections.CollectionManager, name string, defaultFormat collections.DocumentFormat) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(name)
	if err == nil {
		return col, nil
	}
	if defaultFormat == "" {
		return nil, err
	}
	if _, cerr := mgr.CreateCollection(&collections.CollectionMeta{
		Name: name,
		Options: collections.CollectionOptions{
			DocumentFormat: defaultFormat,
		},
	}); cerr != nil {
		if col, oerr := mgr.OpenCollection(name); oerr == nil {
			return col, nil
		}
		return nil, cerr
	}
	return mgr.OpenCollection(name)
}

func normalizeDocFormat(f collections.DocumentFormat) collections.DocumentFormat {
	if f == collections.DocumentFormatDefault {
		return collections.DocumentFormatJSON
	}
	return f
}

func setNestedMap(m map[string]any, path string, val any) {
	parts := strings.Split(path, ".")
	cur := m
	for i := 0; i < len(parts)-1; i++ {
		next, ok := cur[parts[i]].(map[string]any)
		if !ok {
			next = make(map[string]any)
			cur[parts[i]] = next
		}
		cur = next
	}
	cur[parts[len(parts)-1]] = val
}

func getNestedMap(m map[string]any, path string) (any, bool) {
	parts := strings.Split(path, ".")
	var cur any = m
	for _, p := range parts {
		cm, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		v, exists := cm[p]
		if !exists {
			return nil, false
		}
		cur = v
	}
	return cur, true
}

func deleteNestedMap(m map[string]any, path string) {
	parts := strings.Split(path, ".")
	cur := m
	for i := 0; i < len(parts)-1; i++ {
		next, ok := cur[parts[i]].(map[string]any)
		if !ok {
			return
		}
		cur = next
	}
	delete(cur, parts[len(parts)-1])
}

func checkedAddInt64(a, b int64, path string) (int64, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, fmt.Errorf("integer overflow updating field %q", path)
	}
	return a + b, nil
}

func convertJSONNumbersForBSON(v any) (any, error) {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			c, err := convertJSONNumbersForBSON(val)
			if err != nil {
				return nil, err
			}
			x[k] = c
		}
		return x, nil
	case []any:
		for i, elem := range x {
			c, err := convertJSONNumbersForBSON(elem)
			if err != nil {
				return nil, err
			}
			x[i] = c
		}
		return x, nil
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			i, err := strconv.ParseInt(s, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("integer %q out of int64 range for BSON encoding: %w", s, err)
			}
			return i, nil
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, err
		}
		return f, nil
	default:
		return v, nil
	}
}

func hasIncOp(ops []compiledUpdateOp) bool {
	for _, op := range ops {
		if op.Kind == updateOpInc {
			return true
		}
	}
	return false
}

// filterTemplateV1IncOpsForDoc inspects the current values of increment target
// fields on a template-v1 document using RowFieldProjector (without full JSON
// materialization) so SQL NULL/missing operands remain unchanged while numeric
// fields still use the TD1D byte-splice fast-path (with checked int64 overflow).
func filterTemplateV1IncOpsForDoc(
	col *collections.Collection,
	id []byte,
	ops []compiledUpdateOp,
) ([]compiledUpdateOp, bool, error) {
	rawDoc, found, err := col.GetInto(id, nil)
	if err != nil || !found {
		return nil, found, err
	}
	filtered, err := filterTemplateV1IncOpsForRawDoc(col, rawDoc, ops)
	return filtered, true, err
}

func filterTemplateV1IncOpsForRawDoc(
	col *collections.Collection,
	rawDoc []byte,
	ops []compiledUpdateOp,
) ([]compiledUpdateOp, error) {
	incPaths := make([]string, 0, len(ops))
	incOpIdx := make([]int, 0, len(ops))
	for i, op := range ops {
		if op.Kind == updateOpInc {
			incPaths = append(incPaths, op.Path)
			incOpIdx = append(incOpIdx, i)
		}
	}
	proj, err := col.NewRowFieldProjector(incPaths, collections.RowFieldProjectorOptions{})
	if err != nil {
		return nil, err
	}
	defer proj.Close()
	vals := make([]collections.ProjectedScalar, len(incPaths))
	if _, err := proj.Extract(rawDoc, vals); err != nil {
		return nil, err
	}
	skip := make([]bool, len(ops))
	skipCount := 0
	var rewritten []compiledUpdateOp
	ensureRewritten := func() {
		if rewritten == nil {
			rewritten = append([]compiledUpdateOp(nil), ops...)
		}
	}
	for k, oi := range incOpIdx {
		v := vals[k]
		op := ops[oi]
		switch v.Kind {
		case collections.ProjectedScalarMissing, collections.ProjectedScalarNull:
			skip[oi] = true
			skipCount++
		case collections.ProjectedScalarInt64:
			if op.IsUint {
				curNeg := v.Int64 < 0
				var curMag uint64
				if curNeg {
					curMag = uint64(-(v.Int64 + 1)) + 1
				} else {
					curMag = uint64(v.Int64)
				}
				nextVal, err := applyExactSignedMagInc(curNeg, curMag, op)
				if err != nil {
					return nil, err
				}
				ensureRewritten()
				rewritten[oi] = compiledUpdateOp{Path: op.Path, Kind: updateOpSet, Val: nextVal, RowCol: op.RowCol}
			} else if !op.IsFloat {
				if _, err := checkedAddInt64(v.Int64, op.DeltaI64, op.Path); err != nil {
					return nil, err
				}
			}
		case collections.ProjectedScalarUint64:
			if op.IsUint {
				nextVal, err := applyExactSignedMagInc(false, v.Uint64, op)
				if err != nil {
					return nil, err
				}
				ensureRewritten()
				rewritten[oi] = compiledUpdateOp{Path: op.Path, Kind: updateOpSet, Val: nextVal, RowCol: op.RowCol}
			}
		case collections.ProjectedScalarFloat64:
			if op.IsUint {
				ensureRewritten()
				rewritten[oi] = compiledUpdateOp{Path: op.Path, Kind: updateOpSet, Val: query.Float64Value(v.Float64 + opFloatDelta(op)), RowCol: op.RowCol}
			}
		}
	}
	srcOps := ops
	if rewritten != nil {
		srcOps = rewritten
	}
	if skipCount == 0 {
		return srcOps, nil
	}
	out := make([]compiledUpdateOp, 0, len(srcOps)-skipCount)
	for i, op := range srcOps {
		if !skip[i] {
			out = append(out, op)
		}
	}
	return out, nil
}

func rowSchemaColumnByName(schema *collections.RowSchema, name string) (collections.RowColumnDef, bool) {
	if schema == nil {
		return collections.RowColumnDef{}, false
	}
	for _, c := range schema.Columns {
		if c.Name == name {
			return c, true
		}
	}
	return collections.RowColumnDef{}, false
}

func rowSchemaHasColumn(schema *collections.RowSchema, name string) bool {
	_, ok := rowSchemaColumnByName(schema, name)
	return ok
}

func collectionDeclaresTypedColumn(meta collections.CollectionMeta, name string) bool {
	if meta.Options.DeclaredColumns != nil {
		for _, c := range *meta.Options.DeclaredColumns {
			if c == name {
				return true
			}
		}
	}
	if rowSchemaHasColumn(meta.Options.RowSchema, name) {
		return true
	}
	if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil {
		for _, f := range layout.Fields {
			if f.Name == name || f.Path == name {
				return true
			}
		}
	}
	if meta.Options.ColumnSidecars != nil {
		for _, c := range meta.Options.ColumnSidecars.Columns {
			if c.Name == name || c.Path == name {
				return true
			}
		}
	}
	return false
}

func isExplicitZeroColumnTable(meta collections.CollectionMeta) bool {
	return meta.Options.RowSchema == nil &&
		meta.Options.DeclaredColumns != nil &&
		len(*meta.Options.DeclaredColumns) == 0
}

func hasCosineNormalizedF32V1(meta collections.CollectionMeta) bool {
	for _, vi := range meta.VectorIndexes {
		if vi.Representation == collections.VectorIndexRepresentationCosineNormalizedF32V1 {
			return true
		}
	}
	return false
}

func prepareCosineNormalizedF32V1Batch(
	meta collections.CollectionMeta,
	ids [][]byte,
	docs [][]byte,
	explicitID bool,
) ([][]byte, [][]byte, [][]byte, []collections.TypedColumnBatch, error) {
	cfg := meta.Options.ColumnStore
	if cfg == nil {
		return nil, nil, nil, nil, errors.New("treedb/sql: cosine_normalized_f32_v1 table missing typed storage metadata")
	}
	n := len(docs)
	if n == 0 {
		return nil, nil, nil, nil, nil
	}
	normIDs := make([][]byte, n)
	retained := make([][]byte, n)
	canonicalDocs := make([][]byte, n)
	typedCols := make([]collections.TypedColumnBatch, len(cfg.Columns))
	for ci, c := range cfg.Columns {
		typedCols[ci].Name = c.Name
		if c.ValueType == collections.ColumnStoreValueString {
			typedCols[ci].Strings = make([]string, n)
		} else if c.ValueType == collections.ColumnStoreValueFloat32Vector {
			typedCols[ci].Float32Vectors = make([][]float32, n)
		} else {
			return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 unsupported declared column %q", c.Name)
		}
	}

	for i, rawDoc := range docs {
		dec := json.NewDecoder(bytes.NewReader(rawDoc))
		dec.UseNumber()
		var docMap map[string]any
		if err := dec.Decode(&docMap); err != nil || docMap == nil {
			return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 insert row %d must be a JSON object", i)
		}
		rowID := ids[i]
		if !explicitID {
			if rawID, ok := docMap["id"]; ok && rawID != nil {
				switch v := rawID.(type) {
				case string:
					if v != "" {
						rowID = []byte(v)
					}
				case json.Number:
					if len(rowID) == 0 && v.String() != "" {
						rowID = []byte(v.String())
					}
				}
			}
		}
		if len(rowID) == 0 {
			rowID = []byte(fmt.Sprintf("sql_%d_%d", time.Now().UnixNano(), i))
			docMap["id"] = string(rowID)
		} else if _, hasID := docMap["id"]; !hasID {
			docMap["id"] = string(rowID)
		}
		normIDs[i] = rowID

		for ci, c := range cfg.Columns {
			val, exists := docMap[c.Path]
			if !exists || val == nil {
				return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 requires non-null column %q", c.Name)
			}
			switch c.ValueType {
			case collections.ColumnStoreValueString:
				s, ok := val.(string)
				if !ok {
					return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q requires string value", c.Name)
				}
				typedCols[ci].Strings[i] = s
			case collections.ColumnStoreValueFloat32Vector:
				arr, ok := val.([]any)
				if !ok {
					return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q requires float vector", c.Name)
				}
				if len(arr) != c.VectorDims {
					return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q dimension mismatch: got %d want %d", c.Name, len(arr), c.VectorDims)
				}
				vec := make([]float32, len(arr))
				var normSq float64
				for d, elem := range arr {
					var f float64
					switch num := elem.(type) {
					case json.Number:
						parsed, err := num.Float64()
						if err != nil {
							return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q invalid vector element: %w", c.Name, err)
						}
						f = parsed
					case float64:
						f = num
					default:
						return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q element %d is not numeric", c.Name, d)
					}
					if math.IsNaN(f) || math.IsInf(f, 0) {
						return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q element %d must be finite", c.Name, d)
					}
					f32 := float32(f)
					vec[d] = f32
					normSq += float64(f32) * float64(f32)
				}
				if normSq == 0 {
					return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 column %q has zero magnitude", c.Name)
				}
				invNorm := 1.0 / math.Sqrt(normSq)
				for d := range vec {
					vec[d] = float32(float64(vec[d]) * invNorm)
				}
				typedCols[ci].Float32Vectors[i] = vec
				docMap[c.Path] = vec
			}
		}
		canonBytes, err := json.Marshal(docMap)
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 marshal canonical JSON: %w", err)
		}
		canonicalDocs[i] = canonBytes

		for _, c := range cfg.Columns {
			delete(docMap, c.Path)
		}
		retBytes, err := json.Marshal(docMap)
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("treedb/sql: cosine_normalized_f32_v1 marshal retained JSON: %w", err)
		}
		retained[i] = retBytes
	}

	return normIDs, retained, canonicalDocs, typedCols, nil
}

func resolveInsertColumnLayout(meta collections.CollectionMeta, stmt *InsertStmt) (idColIdx int, docColIdx int, err error) {
	if isExplicitZeroColumnTable(meta) && len(stmt.Columns) > 0 {
		return -1, -1, fmt.Errorf("treedb/sql: column %q of relation %q does not exist", stmt.Columns[0], meta.Name)
	}
	seenCols := make(map[string]struct{}, len(stmt.Columns))
	for _, c := range stmt.Columns {
		if _, dup := seenCols[c]; dup {
			return -1, -1, fmt.Errorf("%w: duplicate column %q in INSERT", ErrSyntax, c)
		}
		seenCols[c] = struct{}{}
	}

	idColIdx = -1
	docColIdx = -1
	for i, c := range stmt.Columns {
		if c == "_id" {
			idColIdx = i
		} else if (c == "doc" || c == "_doc") && (len(stmt.Columns) == 1 || (len(stmt.Columns) == 2 && idColIdx >= 0)) {
			docColIdx = i
		}
	}
	// Handle (_id, doc) or (doc, _id) regardless of column order.
	if docColIdx < 0 && len(stmt.Columns) == 2 && idColIdx >= 0 {
		other := 1 - idColIdx
		if stmt.Columns[other] == "doc" || stmt.Columns[other] == "_doc" {
			docColIdx = other
		}
	}

	// If doc/_doc is itself a declared typed column (on a strict RowSchema or a
	// typed-column/hybrid/vector engine), treat it as a regular column value
	// rather than a raw JSON document payload.
	if docColIdx >= 0 && collectionDeclaresTypedColumn(meta, stmt.Columns[docColIdx]) {
		docColIdx = -1
	}
	return idColIdx, docColIdx, nil
}

func nextAutoRowID() []byte {
	return []byte(bson.NewObjectID().Hex())
}

// DeclaredSchemaColumns returns the ordered declared column names for a
// collection, matching positional INSERT column resolution order.
func DeclaredSchemaColumns(meta collections.CollectionMeta) []string {
	if meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) > 0 {
		return append([]string(nil), (*meta.Options.DeclaredColumns)...)
	}
	if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
		cols := make([]string, len(meta.Options.RowSchema.Columns))
		for i, c := range meta.Options.RowSchema.Columns {
			cols[i] = c.Name
		}
		return cols
	}
	if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil && len(layout.Fields) > 0 {
		cols := make([]string, len(layout.Fields))
		for i, f := range layout.Fields {
			cols[i] = f.Name
		}
		return cols
	}
	if meta.Options.ColumnSidecars != nil && len(meta.Options.ColumnSidecars.Columns) > 0 {
		cols := make([]string, len(meta.Options.ColumnSidecars.Columns))
		for i, c := range meta.Options.ColumnSidecars.Columns {
			cols[i] = c.Name
		}
		return cols
	}
	return nil
}

func prepareInsertDocs(
	stmt *InsertStmt,
	params []ParamValue,
	format collections.DocumentFormat,
	idColIdx int,
	docColIdx int,
) ([][]byte, [][]byte, error) {
	return prepareInsertDocsWithMgr(context.Background(), nil, stmt, params, format, idColIdx, docColIdx)
}

func prepareInsertDocsWithMgr(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *InsertStmt,
	params []ParamValue,
	format collections.DocumentFormat,
	idColIdx int,
	docColIdx int,
) ([][]byte, [][]byte, error) {
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, stmt.Table)
	if err != nil {
		return nil, nil, err
	}
	ids := make([][]byte, len(stmt.Rows))
	docs := make([][]byte, len(stmt.Rows))

	for ri, row := range stmt.Rows {
		if len(row) > len(stmt.Columns) {
			return nil, nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(stmt.Columns))
		}
		if idColIdx >= 0 && idColIdx < len(row) {
			iv, err := evalDMLExprWithMgr(row[idColIdx], params, mgr)
			if err != nil {
				return nil, nil, err
			}
			idBytes, err := queryValueToIDBytes(iv)
			if err != nil {
				return nil, nil, err
			}
			ids[ri] = idBytes
		} else {
			ids[ri] = nextAutoRowID()
		}

		if docColIdx >= 0 && docColIdx < len(row) {
			dv, err := evalDMLExprWithMgr(row[docColIdx], params, mgr)
			if err != nil {
				return nil, nil, err
			}
			var raw []byte
			switch dv.Kind {
			case query.KindString, query.KindBytes:
				raw = dv.Bytes
			default:
				return nil, nil, fmt.Errorf("%w: INSERT doc column must be JSON string or bytes", ErrSyntax)
			}
			if len(enumCols) > 0 {
				dec := json.NewDecoder(bytes.NewReader(raw))
				dec.UseNumber()
				var parsed map[string]any
				if dec.Decode(&parsed) == nil && parsed != nil {
					modified := false
					for colName, ut := range enumCols {
						val, present := parsed[colName]
						coerced, changed, err := coerceJSONDocUserTypeValue(ut, val, present, mgr)
						if err != nil {
							return nil, nil, err
						}
						if changed {
							parsed[colName] = coerced
							modified = true
						}
					}
					if modified {
						if enc, err := json.Marshal(parsed); err == nil {
							raw = enc
						}
					}
				}
			}
			encoded, err := encodeRawDocForFormat(raw, format, ids[ri])
			if err != nil {
				return nil, nil, err
			}
			docs[ri] = encoded
		} else {
			docMap := make(map[string]any, len(stmt.Columns))
			providedCols := make(map[string]bool, len(stmt.Columns))
			for ci, colName := range stmt.Columns {
				if ci == idColIdx {
					continue
				}
				if ci >= len(row) {
					setNestedMap(docMap, colName, nil)
					continue
				}
				if isDefaultKeywordExpr(row[ci]) {
					if ut, isDom := enumCols[colName]; isDom && ut.Kind == UserTypeDomain {
						continue
					}
				}
				v, err := evalDMLExprWithMgr(row[ci], params, mgr)
				if err != nil {
					return nil, nil, err
				}
				if ut, isEnum := enumCols[colName]; isEnum {
					if v, err = evalUserTypeCastValue(v, ut); err != nil {
						return nil, nil, err
					}
				}
				setNestedMap(docMap, colName, queryValueToGo(v))
				providedCols[colName] = true
			}
			for colName, ut := range enumCols {
				if ut.Kind != UserTypeDomain || providedCols[colName] {
					continue
				}
				v, err := evalDomainDefaultQueryValueAndValidate(ut, mgr)
				if err != nil {
					return nil, nil, err
				}
				if !v.IsNullOrMissing() {
					setNestedMap(docMap, colName, queryValueToGo(v))
				}
			}
			if format == collections.DocumentFormatBSON && len(ids[ri]) > 0 {
				docMap["_id"] = string(ids[ri])
			}
			encoded, err := encodeMapForFormat(docMap, format)
			if err != nil {
				return nil, nil, err
			}
			docs[ri] = encoded
		}
	}
	return ids, docs, nil
}

type serialSeqKey struct {
	dbID   any
	table  string
	column string
}

var (
	serialSeqMu  sync.Mutex
	serialSeqMap = make(map[serialSeqKey]int64)
)

type persistedSerialRecord struct {
	Table  string `json:"table"`
	Column string `json:"column"`
	Value  int64  `json:"value"`
}

func serialSeqDocID(table, colName string) []byte {
	return []byte(fmt.Sprintf("%d:%s:%s", len(table), table, colName))
}

func serialSeqTablePrefix(table string) string {
	return fmt.Sprintf("%d:%s:", len(table), table)
}

func openOrCreateSequencesCollection(mgr *collections.CollectionManager) (*collections.Collection, error) {
	col, err := mgr.OpenCollection(reservedSequencesCollection)
	if err == nil {
		return col, nil
	}
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	meta := collections.CollectionMeta{
		Name: reservedSequencesCollection,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}
	if _, _, err := mgr.CreateCollectionWithStatus(meta); err != nil {
		return nil, err
	}
	return mgr.OpenCollection(reservedSequencesCollection)
}

func loadPersistedSerialValue(mgr *collections.CollectionManager, table, colName string) (int64, bool, error) {
	if mgr == nil {
		return 0, false, nil
	}
	col, err := mgr.OpenCollection(reservedSequencesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return 0, false, nil
		}
		return 0, false, err
	}
	raw, err := col.Get(serialSeqDocID(table, colName))
	if err != nil {
		return 0, false, err
	}
	if len(raw) == 0 {
		return 0, false, nil
	}
	var rec persistedSerialRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return 0, false, fmt.Errorf("treedb/sql: corrupt SERIAL sequence metadata for %s.%s: %w", table, colName, err)
	}
	return rec.Value, true, nil
}

func savePersistedSerialValue(mgr *collections.CollectionManager, table, colName string, val int64) error {
	if mgr == nil {
		return nil
	}
	col, err := openOrCreateSequencesCollection(mgr)
	if err != nil {
		return err
	}
	id := serialSeqDocID(table, colName)
	payload, err := json.Marshal(persistedSerialRecord{
		Table:  table,
		Column: colName,
		Value:  val,
	})
	if err != nil {
		return err
	}
	existing, err := col.Get(id)
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		matched, err := col.Replace(id, payload)
		if err != nil {
			return err
		}
		if matched {
			return nil
		}
	}
	_, err = col.InsertBatch([][]byte{id}, [][]byte{payload})
	return err
}

func deletePersistedTableSerialSequences(mgr *collections.CollectionManager, table string) {
	if mgr == nil {
		return
	}
	col, err := mgr.OpenCollection(reservedSequencesCollection)
	if err != nil {
		return
	}
	prefix := serialSeqTablePrefix(table)
	var toDelete [][]byte
	_, _ = col.ScanDocumentIDsFunc(math.MaxInt, func(id []byte) (bool, error) {
		if strings.HasPrefix(string(id), prefix) {
			toDelete = append(toDelete, append([]byte(nil), id...))
		}
		return true, nil
	})
	if len(toDelete) > 0 {
		_, _ = col.DeleteBatch(toDelete)
	}
}

func resetTableSerialSequences(mgr *collections.CollectionManager, table string) {
	if mgr == nil {
		return
	}
	dbID := mgr.BackendIdentity()
	serialSeqMu.Lock()
	for k := range serialSeqMap {
		if k.dbID == dbID && k.table == table {
			delete(serialSeqMap, k)
		}
	}
	deletePersistedTableSerialSequences(mgr, table)
	serialSeqMu.Unlock()
}

func initColumnSerialSequence(mgr *collections.CollectionManager, table, colName string, initialVal int64) {
	if mgr == nil {
		return
	}
	key := serialSeqKey{dbID: mgr.BackendIdentity(), table: table, column: colName}
	serialSeqMu.Lock()
	defer serialSeqMu.Unlock()
	if initialVal > 0 {
		serialSeqMap[key] = initialVal
		_ = savePersistedSerialValue(mgr, table, colName, initialVal)
		return
	}
	delete(serialSeqMap, key)
	if col, err := mgr.OpenCollection(reservedSequencesCollection); err == nil {
		_, _ = col.DeleteDocument(serialSeqDocID(table, colName))
	}
}

func seedSerialColumnMax(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	table string,
	colName string,
) (int64, error) {
	if col == nil {
		return 0, nil
	}
	nonEmpty := false
	if _, err := col.ScanDocumentIDsFunc(1, func(_ []byte) (bool, error) {
		nonEmpty = true
		return false, nil
	}); err != nil {
		return 0, err
	}
	if !nonEmpty {
		return 0, nil
	}
	cp, err := query.Compile(col, mgr, query.QueryPlan{
		CollectionName: table,
		PostProject:    []query.NamedExpr{{Name: colName, Expr: query.Field(colName)}},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		return 0, err
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		return 0, err
	}
	var maxVal int64
	for _, r := range res.Rows {
		if len(r.Values) == 0 {
			continue
		}
		v := r.Values[0]
		switch v.Kind {
		case query.KindInt64:
			if v.I64 > maxVal {
				maxVal = v.I64
			}
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 && int64(v.U64) > maxVal {
				maxVal = int64(v.U64)
			}
		}
	}
	return maxVal, nil
}

func nextSerialValue(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	table string,
	colName string,
) (int64, error) {
	var dbID any
	if mgr != nil {
		dbID = mgr.BackendIdentity()
	}
	key := serialSeqKey{dbID: dbID, table: table, column: colName}
	serialSeqMu.Lock()
	cur, ok := serialSeqMap[key]
	serialSeqMu.Unlock()
	if !ok {
		persisted, _, err := loadPersistedSerialValue(mgr, table, colName)
		if err != nil {
			return 0, err
		}
		maxVal, err := seedSerialColumnMax(ctx, mgr, col, table, colName)
		if err != nil {
			return 0, err
		}
		if persisted > maxVal {
			maxVal = persisted
		}
		serialSeqMu.Lock()
		defer serialSeqMu.Unlock()
		if existing, exists := serialSeqMap[key]; !exists || maxVal > existing {
			serialSeqMap[key] = maxVal
		}
		cur = serialSeqMap[key]
		if cur == math.MaxInt64 {
			return 0, fmt.Errorf("treedb/sql: SERIAL sequence overflow on column %q", colName)
		}
		next := cur + 1
		if err := savePersistedSerialValue(mgr, table, colName, next); err != nil {
			return 0, err
		}
		serialSeqMap[key] = next
		return next, nil
	}
	serialSeqMu.Lock()
	defer serialSeqMu.Unlock()
	cur = serialSeqMap[key]
	if cur == math.MaxInt64 {
		return 0, fmt.Errorf("treedb/sql: SERIAL sequence overflow on column %q", colName)
	}
	next := cur + 1
	if err := savePersistedSerialValue(mgr, table, colName, next); err != nil {
		return 0, err
	}
	serialSeqMap[key] = next
	return next, nil
}

func observeSerialValue(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	table string,
	colName string,
	val int64,
) error {
	var dbID any
	if mgr != nil {
		dbID = mgr.BackendIdentity()
	}
	key := serialSeqKey{dbID: dbID, table: table, column: colName}
	serialSeqMu.Lock()
	cur, ok := serialSeqMap[key]
	if ok {
		if val > cur {
			if err := savePersistedSerialValue(mgr, table, colName, val); err != nil {
				serialSeqMu.Unlock()
				return err
			}
			serialSeqMap[key] = val
		}
		serialSeqMu.Unlock()
		return nil
	}
	serialSeqMu.Unlock()
	persisted, _, err := loadPersistedSerialValue(mgr, table, colName)
	if err != nil {
		return err
	}
	maxVal, err := seedSerialColumnMax(ctx, mgr, col, table, colName)
	if err != nil {
		return err
	}
	if persisted > maxVal {
		maxVal = persisted
	}
	if val > maxVal {
		maxVal = val
	}
	serialSeqMu.Lock()
	defer serialSeqMu.Unlock()
	if existing, exists := serialSeqMap[key]; !exists || maxVal > existing {
		if err := savePersistedSerialValue(mgr, table, colName, maxVal); err != nil {
			return err
		}
		serialSeqMap[key] = maxVal
	}
	return nil
}

func isDefaultKeywordExpr(expr Expr) bool {
	id, ok := expr.(*IdentExpr)
	return ok && len(id.Parts) == 1 && strings.EqualFold(id.Parts[0], "DEFAULT")
}

func execInsertRowSchema(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	schema *collections.RowSchema,
	stmt *InsertStmt,
	params []ParamValue,
	idColIdx int,
) (int64, error) {
	ids, rowValues, err := prepareInsertRowSchema(ctx, mgr, col, schema, stmt, params, idColIdx)
	if err != nil {
		return 0, err
	}
	if _, err := col.InsertRowBatch(ids, rowValues); err != nil {
		return 0, err
	}
	return int64(len(stmt.Rows)), nil
}

func prepareInsertRowSchema(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	schema *collections.RowSchema,
	stmt *InsertStmt,
	params []ParamValue,
	idColIdx int,
) ([][]byte, [][]collections.RowValue, error) {
	numSchemaCols := len(schema.Columns)
	schemaColByName := make(map[string]int, numSchemaCols)
	pkSchemaIdx := -1
	for i, sc := range schema.Columns {
		schemaColByName[sc.Name] = i
		if sc.PrimaryKey {
			pkSchemaIdx = i
		}
	}
	idSchemaIdx := -1
	if idx, ok := schemaColByName["_id"]; ok {
		idSchemaIdx = idx
	}
	hasDeclaredIDCol := idSchemaIdx >= 0

	cols := stmt.Columns
	if len(cols) == 0 {
		if numSchemaCols == 0 {
			return nil, nil, fmt.Errorf("treedb/sql: positional INSERT INTO %q requires declared schema columns; specify an explicit column list", stmt.Table)
		}
		cols = make([]string, numSchemaCols)
		for i, sc := range schema.Columns {
			cols[i] = sc.Name
		}
		idColIdx = idSchemaIdx
	}

	// Map each INSERT column to its schema index; reject unknown columns fail-closed.
	insertToSchema := make([]int, len(cols))
	provided := make([]bool, numSchemaCols)
	for ci, colName := range cols {
		if ci == idColIdx {
			if hasDeclaredIDCol {
				insertToSchema[ci] = idSchemaIdx
				provided[idSchemaIdx] = true
			} else {
				insertToSchema[ci] = -1
			}
			continue
		}
		si, ok := schemaColByName[colName]
		if !ok {
			return nil, nil, fmt.Errorf("treedb/sql: unknown column %q for row_schema table %q", colName, stmt.Table)
		}
		insertToSchema[ci] = si
		provided[si] = true
	}
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, stmt.Table)
	if err != nil {
		return nil, nil, err
	}
	for si, sc := range schema.Columns {
		if !provided[si] && !sc.Nullable && !sc.AutoIncrement && sc.GeneratedExpr == "" && !hasEffectiveDomainDefault(enumCols, sc.Name) {
			return nil, nil, fmt.Errorf("treedb/sql: missing required NOT NULL column %q in INSERT into %q", sc.Name, stmt.Table)
		}
	}

	ids := make([][]byte, len(stmt.Rows))
	rowValues := make([][]collections.RowValue, len(stmt.Rows))

	for ri, row := range stmt.Rows {
		if len(row) > len(cols) {
			return nil, nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(cols))
		}
		for ci := len(row); ci < len(cols); ci++ {
			si := insertToSchema[ci]
			if si >= 0 && !schema.Columns[si].Nullable && !schema.Columns[si].AutoIncrement && schema.Columns[si].GeneratedExpr == "" && !hasEffectiveDomainDefault(enumCols, schema.Columns[si].Name) {
				return nil, nil, fmt.Errorf("treedb/sql: missing required NOT NULL column %q in INSERT into %q", schema.Columns[si].Name, stmt.Table)
			}
		}
		cells := make([]collections.RowValue, numSchemaCols)
		assigned := make([]bool, numSchemaCols)
		for si := range cells {
			cells[si] = collections.RowNull()
		}
		var explicitID []byte
		if idColIdx >= 0 && idColIdx < len(row) && !hasDeclaredIDCol {
			iv, err := evalDMLExpr(row[idColIdx], params)
			if err != nil {
				return nil, nil, err
			}
			idBytes, err := queryValueToIDBytes(iv)
			if err != nil {
				return nil, nil, err
			}
			explicitID = idBytes
		}
		for ci, expr := range row {
			si := insertToSchema[ci]
			if si < 0 {
				continue
			}
			sc := schema.Columns[si]
			if sc.GeneratedExpr != "" {
				if isDefaultKeywordExpr(expr) {
					continue
				}
				return nil, nil, errGeneratedInsertWrite(sc.Name)
			}
			if isDefaultKeywordExpr(expr) {
				if sc.AutoIncrement {
					continue
				}
				if ut, isDom := enumCols[sc.Name]; isDom && ut.Kind == UserTypeDomain {
					continue
				}
				if !sc.Nullable {
					return nil, nil, fmt.Errorf("treedb/sql: column %q is NOT NULL", sc.Name)
				}
				continue
			}
			rv, err := evalExprToRowValueWithMgr(expr, params, sc, mgr)
			if err != nil {
				return nil, nil, err
			}
			if ut, isEnum := enumCols[sc.Name]; isEnum {
				if ut.Kind == UserTypeDomain {
					rv, err = coerceRowValueForDomain(ut, sc, rv)
					if err != nil {
						return nil, nil, err
					}
				} else if err := validateRowValueForEnum(ut, rv); err != nil {
					return nil, nil, err
				}
			}
			cells[si] = rv
			assigned[si] = true
			if sc.AutoIncrement && !rv.IsNull {
				var obsVal int64
				if sc.Type == collections.RowColUint64 {
					if rv.Uint64 > math.MaxInt64 {
						obsVal = math.MaxInt64
					} else {
						obsVal = int64(rv.Uint64)
					}
				} else {
					obsVal = rv.Int64
				}
				if err := observeSerialValue(ctx, mgr, col, stmt.Table, sc.Name, obsVal); err != nil {
					return nil, nil, err
				}
			}
		}
		for si, sc := range schema.Columns {
			if sc.AutoIncrement && !assigned[si] {
				nextVal, err := nextSerialValue(ctx, mgr, col, stmt.Table, sc.Name)
				if err != nil {
					return nil, nil, err
				}
				if sc.Type == collections.RowColUint64 {
					cells[si] = collections.RowUint64(uint64(nextVal))
				} else {
					cells[si] = collections.RowInt64(nextVal)
				}
				assigned[si] = true
			} else if !assigned[si] && sc.GeneratedExpr == "" {
				if ut, ok := enumCols[sc.Name]; ok && ut.Kind == UserTypeDomain {
					rv, err := evalDomainDefaultAndValidate(ut, sc, mgr)
					if err != nil {
						return nil, nil, err
					}
					cells[si] = rv
					assigned[si] = true
				}
			}
		}
		if hasDeclaredIDCol && pkSchemaIdx < 0 && !assigned[idSchemaIdx] && cells[idSchemaIdx].IsNull && schema.Columns[idSchemaIdx].GeneratedExpr == "" {
			genID := nextAutoRowID()
			cells[idSchemaIdx] = collections.RowString(string(genID))
			explicitID = genID
		}
		if rowSchemaHasGeneratedCols(schema) {
			if err := evalGeneratedColsOnRowValues(stmt.Table, schema, cells); err != nil {
				return nil, nil, err
			}
			for si, sc := range schema.Columns {
				if sc.GeneratedExpr == "" {
					continue
				}
				if ut, isUT := enumCols[sc.Name]; isUT {
					rv, err := validateGeneratedColUserType(ut, sc, cells[si])
					if err != nil {
						return nil, nil, err
					}
					cells[si] = rv
				}
			}
		}
		if idColIdx >= 0 && idColIdx < len(row) && hasDeclaredIDCol {
			idBytes, err := rowValueToIDBytes(schema.Columns[idSchemaIdx], cells[idSchemaIdx])
			if err != nil {
				return nil, nil, err
			}
			explicitID = idBytes
		}

		if pkSchemaIdx >= 0 && pkSchemaIdx != idSchemaIdx {
			pkID, err := rowValueToIDBytes(schema.Columns[pkSchemaIdx], cells[pkSchemaIdx])
			if err != nil {
				return nil, nil, err
			}
			if idColIdx >= 0 && idColIdx < len(row) && !bytes.Equal(explicitID, pkID) {
				return nil, nil, fmt.Errorf("treedb/sql: explicit _id %q conflicts with PRIMARY KEY column %q value %q", string(explicitID), schema.Columns[pkSchemaIdx].Name, string(pkID))
			}
			ids[ri] = pkID
		} else if len(explicitID) > 0 {
			ids[ri] = explicitID
		} else if pkSchemaIdx >= 0 {
			idBytes, err := rowValueToIDBytes(schema.Columns[pkSchemaIdx], cells[pkSchemaIdx])
			if err != nil {
				return nil, nil, err
			}
			ids[ri] = idBytes
		} else {
			genID := nextAutoRowID()
			ids[ri] = genID
			if hasDeclaredIDCol && cells[idSchemaIdx].IsNull {
				cells[idSchemaIdx] = collections.RowString(string(genID))
			}
		}
		rowValues[ri] = cells
	}

	return ids, rowValues, nil
}

func evalExprToRowValue(expr Expr, params []ParamValue, col collections.RowColumnDef) (collections.RowValue, error) {
	return evalExprToRowValueWithMgr(expr, params, col, nil)
}

func evalExprToRowValueWithMgr(expr Expr, params []ParamValue, col collections.RowColumnDef, mgr *collections.CollectionManager) (collections.RowValue, error) {
	if pe, ok := expr.(*ParamExpr); ok {
		if pe.Index < 0 || pe.Index >= len(params) {
			return collections.RowValue{}, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, pe.Index+1)
		}
		if params[pe.Index].IsVec {
			if col.Type != collections.RowColFloat32Vector {
				return collections.RowValue{}, fmt.Errorf("treedb/sql: vector parameter cannot be assigned to %s column %q", col.Type, col.Name)
			}
			if params[pe.Index].Vec == nil {
				if !col.Nullable {
					return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q is NOT NULL", col.Name)
				}
				return collections.RowNull(), nil
			}
			return collections.RowFloat32Vector(params[pe.Index].Vec), nil
		}
	}
	v, err := evalDMLExprWithMgr(expr, params, mgr)
	if err != nil {
		return collections.RowValue{}, err
	}
	if v.IsNullOrMissing() {
		if !col.Nullable {
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q is NOT NULL", col.Name)
		}
		return collections.RowNull(), nil
	}
	switch col.Type {
	case collections.RowColInt64:
		switch v.Kind {
		case query.KindInt64:
			return collections.RowInt64(v.I64), nil
		case query.KindUint64:
			if v.U64 > math.MaxInt64 {
				return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q int64 overflow", col.Name)
			}
			return collections.RowInt64(int64(v.U64)), nil
		default:
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires int64", col.Name)
		}
	case collections.RowColUint64:
		switch v.Kind {
		case query.KindInt64:
			if v.I64 < 0 {
				return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires non-negative uint64", col.Name)
			}
			return collections.RowUint64(uint64(v.I64)), nil
		case query.KindUint64:
			return collections.RowUint64(v.U64), nil
		default:
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires uint64", col.Name)
		}
	case collections.RowColFloat64:
		switch v.Kind {
		case query.KindFloat64:
			return collections.RowFloat64(v.F64), nil
		case query.KindInt64:
			return collections.RowFloat64(float64(v.I64)), nil
		case query.KindUint64:
			return collections.RowFloat64(float64(v.U64)), nil
		default:
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires float64", col.Name)
		}
	case collections.RowColBool:
		if v.Kind != query.KindBool {
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires bool", col.Name)
		}
		return collections.RowBool(v.Bool), nil
	case collections.RowColString:
		if v.Kind != query.KindString {
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires string", col.Name)
		}
		return collections.RowString(v.AsString()), nil
	case collections.RowColBytes:
		switch v.Kind {
		case query.KindBytes:
			return collections.RowBytes(append([]byte(nil), v.Bytes...)), nil
		case query.KindString:
			s := v.AsString()
			if strings.HasPrefix(s, "\\x") || strings.HasPrefix(s, "\\X") {
				decoded, err := hex.DecodeString(s[2:])
				if err != nil {
					return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q invalid hex bytea literal: %w", col.Name, err)
				}
				return collections.RowBytes(decoded), nil
			}
			decoded, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires bytes, hex (\\x...), or valid base64 string: %w", col.Name, err)
			}
			return collections.RowBytes(decoded), nil
		default:
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires bytes or valid base64 string", col.Name)
		}
	case collections.RowColJSON:
		if col.ArrayElementType != "" {
			return evalArrayColRowValue(v, col)
		}
		switch v.Kind {
		case query.KindString, query.KindBytes:
			if !json.Valid(v.Bytes) {
				return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires valid JSON", col.Name)
			}
			return collections.RowJSON(append([]byte(nil), v.Bytes...)), nil
		default:
			sanitized, _ := sanitizeForJSON(queryValueToGo(v))
			b, err := json.Marshal(sanitized)
			if err != nil {
				return collections.RowValue{}, err
			}
			return collections.RowJSON(b), nil
		}
	case collections.RowColFloat32Vector:
		if v.Kind == query.KindArray {
			vec := make([]float32, len(v.Elems))
			for i, e := range v.Elems {
				f, ok := e.AsFloat64()
				if !ok {
					return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires numeric float32 vector elements", col.Name)
				}
				vec[i] = float32(f)
			}
			return collections.RowFloat32Vector(vec), nil
		}
		return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires float32 vector", col.Name)
	default:
		return collections.RowValue{}, fmt.Errorf("treedb/sql: unsupported row_schema type %q for column %q", col.Type, col.Name)
	}
}

func updateAssignmentsTouchPrimaryKey(schema *collections.RowSchema, assignments []Assignment) bool {
	if schema == nil {
		return false
	}
	var genPKExpr Expr
	for _, sc := range schema.Columns {
		if sc.PrimaryKey && sc.GeneratedExpr != "" {
			if e, err := parseGeneratedExprCached(sc.GeneratedExpr); err == nil {
				genPKExpr = e
			}
			break
		}
	}
	for _, a := range assignments {
		if a.Column == "_id" {
			continue
		}
		top := a.Column
		if dot := strings.IndexByte(a.Column, '.'); dot >= 0 {
			top = a.Column[:dot]
		} else if sc, ok := rowSchemaColumnByName(schema, a.Column); ok && sc.PrimaryKey {
			return true
		}
		if genPKExpr != nil && exprReferencesColumn("", top, genPKExpr) {
			return true
		}
	}
	return false
}

func rowValueToIDBytes(col collections.RowColumnDef, v collections.RowValue) ([]byte, error) {
	return EncodeRowPrimaryKeyID(col, v)
}

func materializeSelectForInsert(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sel *SelectStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) (int, [][]query.Value, error) {
	cols, rows, err := materializeSelectWithCols(ctx, mgr, sel, params, qOpts)
	if err != nil {
		return 0, nil, err
	}
	return len(cols), rows, nil
}

func materializeSelectWithCols(
	ctx context.Context,
	mgr *collections.CollectionManager,
	sel *SelectStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) ([]string, [][]query.Value, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if sel.Explain {
		return nil, nil, fmt.Errorf("%w: EXPLAIN is not allowed in SELECT materialization", ErrUnsupportedSQL)
	}
	selIsPart, pErr := selectInvolvesPartitionedParent(mgr, sel)
	if pErr != nil {
		return nil, nil, pErr
	}
	if sel.HasExtended || selIsPart {
		rows, err := execExtendedSelect(ctx, mgr, sel, params, qOpts)
		if err != nil {
			return nil, nil, err
		}
		return drainDriverRowsWithCols(rows)
	}
	col, err := mgr.OpenCollection(sel.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			if _, isView, vErr := lookupView(ctx, mgr, sel.From.Name); (vErr == nil && isView) || isVirtualCatalogTable(sel.From.Name) {
				rows, err := execExtendedSelect(ctx, mgr, sel, params, qOpts)
				if err != nil {
					return nil, nil, err
				}
				return drainDriverRowsWithCols(rows)
			}
		}
		return nil, nil, err
	}
	if sel.Join != nil {
		if _, jErr := mgr.OpenCollection(sel.Join.Table); errors.Is(jErr, collections.ErrCollectionNotFound) {
			if _, isView, vErr := lookupView(ctx, mgr, sel.Join.Table); (vErr == nil && isView) || isVirtualCatalogTable(sel.Join.Table) {
				rows, err := execExtendedSelect(ctx, mgr, sel, params, qOpts)
				if err != nil {
					return nil, nil, err
				}
				return drainDriverRowsWithCols(rows)
			}
		}
		if postJoinUnnestResolvesToJoin(mgr, sel, nil) {
			rows, err := execExtendedSelect(ctx, mgr, sel, params, qOpts)
			if err != nil {
				return nil, nil, err
			}
			return drainDriverRowsWithCols(rows)
		}
	}
	cs, err := compileSelectWithContext(ctx, col, mgr, sel, params, qOpts, DatabaseNameFromContext(ctx))
	if err != nil {
		return nil, nil, err
	}
	if cs.LimitZero {
		cols := append([]string(nil), cs.Columns...)
		return cols, nil, nil
	}
	res, err := cs.Plan.Execute(ctx)
	if err != nil {
		return nil, nil, err
	}
	return drainDriverRowsWithCols(newQueryRows(cs, res))
}

func drainDriverRowsWithCols(rows driver.Rows) ([]string, [][]query.Value, error) {
	cols := append([]string(nil), rows.Columns()...)
	_, vals, err := drainDriverRowsToQueryValues(rows)
	if err != nil {
		return nil, nil, err
	}
	return cols, vals, nil
}

func drainDriverRowsToQueryValues(rows driver.Rows) (int, [][]query.Value, error) {
	defer func() { _ = rows.Close() }()
	if mt, ok := rows.(*memTableRows); ok {
		nCols := len(mt.cols)
		out := make([][]query.Value, len(mt.rows))
		for i, r := range mt.rows {
			rowCopy := make([]query.Value, nCols)
			for j := 0; j < nCols; j++ {
				if j < len(r) && r[j].Kind != query.KindMissing {
					rowCopy[j] = r[j]
				} else {
					rowCopy[j] = query.NullValue()
				}
			}
			out[i] = rowCopy
		}
		return nCols, out, nil
	}
	if qr, ok := rows.(*queryRows); ok {
		return drainQueryRowsNative(qr)
	}
	nCols := len(rows.Columns())
	dest := make([]driver.Value, nCols)
	var out [][]query.Value
	for {
		err := rows.Next(dest)
		if errors.Is(err, io.EOF) {
			return nCols, out, nil
		}
		if err != nil {
			return 0, nil, err
		}
		rowVals := make([]query.Value, nCols)
		for i, dv := range dest {
			rowVals[i] = driverValueToQueryValue(dv)
		}
		out = append(out, rowVals)
	}
}

func driverValueToQueryValue(dv driver.Value) query.Value {
	switch v := dv.(type) {
	case nil:
		return query.NullValue()
	case bool:
		return query.BoolValue(v)
	case int64:
		return query.Int64Value(v)
	case float64:
		return query.Float64Value(v)
	case string:
		return query.StringValue(v)
	case []byte:
		return query.BytesValue(append([]byte(nil), v...))
	case time.Time:
		return query.StringValue(v.UTC().Format(time.RFC3339Nano))
	default:
		return query.StringValue(fmt.Sprint(v))
	}
}

func valuesToLiteralExprRows(rows [][]query.Value) [][]Expr {
	if len(rows) == 0 {
		return nil
	}
	out := make([][]Expr, len(rows))
	for i, r := range rows {
		exprRow := make([]Expr, len(r))
		for j, v := range r {
			if v.Kind == query.KindMissing {
				v = query.NullValue()
			}
			exprRow[j] = &LiteralExpr{Val: v}
		}
		out[i] = exprRow
	}
	return out
}

func drainQueryRowsNative(r *queryRows) (int, [][]query.Value, error) {
	nCols := len(r.cols)
	var out [][]query.Value
	for {
		if r.postDistinct && r.postLimit > 0 && r.postEmitted >= r.postLimit {
			return nCols, out, nil
		}
		if r.pos >= len(r.rows) {
			return nCols, out, nil
		}
		row := r.rows[r.pos]
		r.pos++

		vals := make([]query.Value, nCols)
		for i := range vals {
			vals[i] = query.NullValue()
		}
		if len(r.joinExtracts) > 0 {
			for _, je := range r.joinExtracts {
				if je.OutColIdx < 0 || je.OutColIdx >= nCols {
					continue
				}
				var v query.Value
				if je.SourceColIdx >= 0 && je.SourceColIdx < len(row.Values) {
					v = row.Values[je.SourceColIdx]
				}
				if je.Field != "" {
					v = lookupObjectPath(v, je.Field)
				}
				nv, err := materializeNativeQueryColValue(r, je.OutColIdx, v)
				if err != nil {
					return 0, nil, err
				}
				vals[je.OutColIdx] = nv
			}
		} else {
			for i := 0; i < nCols; i++ {
				if i >= len(row.Values) {
					vals[i] = query.NullValue()
					continue
				}
				nv, err := materializeNativeQueryColValue(r, i, row.Values[i])
				if err != nil {
					return 0, nil, err
				}
				vals[i] = nv
			}
		}

		if r.postDistinct {
			dest := make([]driver.Value, nCols)
			for i, v := range vals {
				dv, err := queryValueToDriverValue(v)
				if err != nil {
					return 0, nil, err
				}
				dest[i] = dv
			}
			key := formatDistinctRowKey(dest)
			if _, dup := r.seenDistinct[key]; dup {
				continue
			}
			r.seenDistinct[key] = struct{}{}
			if r.postSkipped < r.postOffset {
				r.postSkipped++
				continue
			}
			r.postEmitted++
		}
		out = append(out, vals)
	}
}

func materializeNativeQueryColValue(r *queryRows, colIdx int, v query.Value) (query.Value, error) {
	if colIdx == r.docColIdx {
		dv, err := r.formatDocValue(v)
		if err != nil {
			return query.Value{}, err
		}
		return driverValueToQueryValue(dv), nil
	}
	if colIdx < len(r.asTextCols) && r.asTextCols[colIdx] {
		dv, err := queryValueToTextDriverValue(v)
		if err != nil {
			return query.Value{}, err
		}
		return driverValueToQueryValue(dv), nil
	}
	if v.Kind == query.KindMissing {
		return query.NullValue(), nil
	}
	return v, nil
}

func dmlImplicitAlias(table string) string {
	if strings.Contains(table, ".") {
		return bareTableQualifier(table)
	}
	return ""
}

func dmlTargetAlias(table, alias string) string {
	if alias != "" {
		return alias
	}
	return dmlImplicitAlias(table)
}

type multiDMLJoinResult struct {
	ec         *extendedExecCtx
	curScope   *outerScope
	joinedTbl  *memTable
	fromTbl    *memTable
	nTarget    int
	matchedIDs [][]byte
}

// evalMultiDMLJoin evaluates the target table cross-joined with the FROM/USING
// table list and filtered by WHERE, deduplicating matched rows by target _id
// (keeping the first matched source row per target row, matching PostgreSQL
// UPDATE ... FROM and DELETE ... USING semantics).
//
// When loadTable is non-nil (explicit MVCC transactions), all collections are
// loaded through the transaction's RYOW snapshot.
func evalMultiDMLJoin(
	ctx context.Context,
	mgr *collections.CollectionManager,
	targetTable string,
	targetAlias string,
	fromRef *TableRef,
	fromJoins []*JoinClause,
	where Expr,
	params []ParamValue,
	qOpts query.QueryOptions,
	budget *memBudget,
	loadTable extendedTableLoader,
) (*multiDMLJoinResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if budget == nil {
		budget = newMemBudget(qOpts)
	}
	qParams := make([]query.Value, len(params))
	for i, p := range params {
		if p.IsVec {
			qParams[i] = query.NullValue()
		} else {
			qParams[i] = p.Val
		}
	}
	ec := &extendedExecCtx{
		ctx:          ctx,
		mgr:          mgr,
		params:       params,
		qParams:      qParams,
		opts:         qOpts,
		budget:       budget,
		ctes:         make(map[string]*memTable),
		visitedViews: make(map[string]bool),
		loadTable:    loadTable,
	}

	effTargetAlias := targetAlias
	if effTargetAlias == "" {
		effTargetAlias = bareTableQualifier(targetTable)
	}
	targetTbl, err := ec.loadTableSource(targetTable, effTargetAlias)
	if err != nil {
		return nil, err
	}
	targetIDSlot := -1
	for i, c := range targetTbl.columns {
		if c == "_id" {
			targetIDSlot = i
			break
		}
	}
	if targetIDSlot < 0 {
		return nil, fmt.Errorf("treedb/sql: target table %q is missing internal _id column", targetTable)
	}

	// Evaluate the FROM / USING table source list into fromTbl.
	fromAlias := fromRef.Alias
	if fromAlias == "" {
		if fromRef.TableFunc != nil {
			fromAlias = strings.ToLower(fromRef.TableFunc.Name)
		} else {
			fromAlias = bareTableQualifier(fromRef.Name)
		}
	}
	if fromRef.Lateral {
		return nil, fmt.Errorf("%w: LATERAL is not supported in UPDATE FROM / DELETE USING", ErrUnsupportedSQL)
	}
	var fromTbl *memTable
	if fromRef.TableFunc != nil {
		fromTbl, err = ec.evalTableFunc(fromRef.TableFunc, fromRef.Alias, fromRef.ColumnAliases, nil)
		if err != nil {
			return nil, err
		}
	} else if fromRef.Subquery != nil {
		subTbl, sErr := ec.evalSelect(fromRef.Subquery, nil)
		if sErr != nil {
			return nil, sErr
		}
		subTbl = normalizeDerivedMemTable(subTbl, fromRef.Subquery)
		if len(fromRef.ColumnAliases) > 0 {
			subTbl, sErr = renameMemTableColumns(subTbl, fromRef.Alias, fromRef.ColumnAliases)
			if sErr != nil {
				return nil, sErr
			}
		}
		fromTbl = subTbl.cloneWithAlias(fromRef.Alias, "")
	} else {
		fromTbl, err = ec.loadTableSource(fromRef.Name, fromAlias)
		if err != nil {
			return nil, err
		}
	}

	for idx, j := range fromJoins {
		if j.Lateral {
			return nil, fmt.Errorf("%w: LATERAL is not supported in UPDATE FROM / DELETE USING", ErrUnsupportedSQL)
		}
		rightAlias := j.Alias
		if rightAlias == "" {
			if j.TableFunc != nil {
				rightAlias = strings.ToLower(j.TableFunc.Name)
			} else {
				rightAlias = bareTableQualifier(j.Table)
			}
		}
		var rightTbl *memTable
		var jErr error
		if j.TableFunc != nil {
			rightTbl, jErr = ec.evalTableFunc(j.TableFunc, j.Alias, j.ColumnAliases, nil)
			if jErr != nil {
				return nil, jErr
			}
		} else if j.Subquery != nil {
			subTbl, sErr := ec.evalSelect(j.Subquery, nil)
			if sErr != nil {
				return nil, sErr
			}
			subTbl = normalizeDerivedMemTable(subTbl, j.Subquery)
			if len(j.ColumnAliases) > 0 {
				subTbl, sErr = renameMemTableColumns(subTbl, rightAlias, j.ColumnAliases)
				if sErr != nil {
					return nil, sErr
				}
			}
			rightTbl = subTbl.cloneWithAlias(rightAlias, "")
		} else {
			rightTbl, jErr = ec.loadTableSource(j.Table, rightAlias)
			if jErr != nil {
				return nil, jErr
			}
		}
		lAlias, lTable := "", ""
		if idx == 0 {
			lAlias = fromAlias
			lTable = fromRef.Name
		}
		fromTbl, jErr = ec.execMemJoin(fromTbl, lAlias, lTable, rightTbl, rightAlias, j)
		if jErr != nil {
			return nil, jErr
		}
	}

	// Build combined schema for targetTbl CROSS JOIN fromTbl.
	nTarget := len(targetTbl.columns)
	nFrom := len(fromTbl.columns)
	outCols := make([]string, 0, nTarget+nFrom)
	outCols = append(outCols, targetTbl.columns...)
	outCols = append(outCols, fromTbl.columns...)

	var outHidden []bool
	if len(targetTbl.hidden) > 0 || len(fromTbl.hidden) > 0 {
		outHidden = make([]bool, nTarget+nFrom)
		copy(outHidden[:nTarget], targetTbl.hidden)
		copy(outHidden[nTarget:], fromTbl.hidden)
	}

	colIdx := make(map[string]int, nTarget*2+len(fromTbl.colIndex)+nFrom)
	outRoots := make(map[string]bool, 4+len(fromTbl.rootAliases))

	// Register target qualified names first.
	// When an explicit alias is given on the target (e.g. UPDATE emp AS e FROM emp),
	// PostgreSQL exposes only the alias "e" for target so "emp" can bind to FROM.
	if targetAlias != "" {
		for i, c := range targetTbl.columns {
			colIdx[targetAlias+"."+c] = i
		}
		outRoots[targetAlias] = true
	} else {
		bareTarget := bareTableQualifier(targetTable)
		for i, c := range targetTbl.columns {
			colIdx[targetTable+"."+c] = i
			if bareTarget != "" && bareTarget != targetTable {
				colIdx[bareTarget+"."+c] = i
			}
		}
		outRoots[targetTable] = true
		if bareTarget != "" {
			outRoots[bareTarget] = true
		}
	}

	// Register qualified names from fromTbl (preserving all joined aliases).
	for k, idx := range fromTbl.colIndex {
		if strings.Contains(k, ".") {
			if _, exists := colIdx[k]; !exists {
				colIdx[k] = nTarget + idx
			}
		}
	}
	for k, v := range fromTbl.rootAliases {
		outRoots[k] = v
	}

	// Register unqualified names (target first, then fromTbl if not colliding).
	for i, c := range targetTbl.columns {
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = i
		}
	}
	for i, c := range fromTbl.columns {
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = nTarget + i
		}
	}

	joinedTbl := &memTable{
		columns:       outCols,
		hidden:        outHidden,
		colIndex:      colIdx,
		rootAliases:   outRoots,
		databaseName:  DatabaseNameFromContext(ctx),
		sessionLookup: SessionParamLookupFromContext(ctx),
	}

	curScope := &outerScope{
		aliases: make(map[string]bool, len(outRoots)+2),
		columns: make(map[string]bool, len(outCols)),
	}
	for k, v := range outRoots {
		curScope.aliases[k] = v
	}
	for _, c := range outCols {
		curScope.columns[c] = true
	}

	var whereCE *compiledMemExpr
	if where != nil {
		resolvedWhere, err := ec.resolveSubqueriesInExpr(where, curScope, joinedTbl)
		if err != nil {
			return nil, err
		}
		whereCE, err = compileMemExpr(resolvedWhere, joinedTbl, params)
		if err != nil {
			return nil, err
		}
	}

	matchedIDs := make([][]byte, 0, len(targetTbl.rows))
	if len(targetTbl.rows) > 0 && len(fromTbl.rows) > 0 {
		seenIDs := make(map[string]struct{}, len(targetTbl.rows))
		scratch := make([]query.Value, nTarget+nFrom)
		var evalCount int
		for _, tRow := range targetTbl.rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var idBytes []byte
			v := tRow[targetIDSlot]
			switch v.Kind {
			case query.KindBytes:
				idBytes = append([]byte(nil), v.Bytes...)
			default:
				idBytes = []byte(v.AsString())
			}
			if _, dup := seenIDs[string(idBytes)]; dup {
				continue
			}
			copy(scratch[:nTarget], tRow)
			for _, fRow := range fromTbl.rows {
				evalCount++
				if evalCount&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				copy(scratch[nTarget:], fRow)
				matched := true
				if whereCE != nil {
					var bErr error
					matched, bErr = whereCE.evalBool(scratch)
					if bErr != nil {
						return nil, bErr
					}
				}
				if matched {
					seenIDs[string(idBytes)] = struct{}{}
					rowCopy := make([]query.Value, nTarget+nFrom)
					copy(rowCopy, scratch)
					if err := budget.addValues(rowCopy); err != nil {
						return nil, err
					}
					if err := budget.addBytes(int64(len(idBytes)) + 24); err != nil {
						return nil, err
					}
					joinedTbl.rows = append(joinedTbl.rows, rowCopy)
					matchedIDs = append(matchedIDs, idBytes)
					// PostgreSQL semantics: each target row is updated/deleted at most once
					// using the first matching joined row.
					break
				}
			}
		}
	}

	return &multiDMLJoinResult{
		ec:         ec,
		curScope:   curScope,
		joinedTbl:  joinedTbl,
		fromTbl:    fromTbl,
		nTarget:    nTarget,
		matchedIDs: matchedIDs,
	}, nil
}

// evalMultiUpdateOps validates all SET assignment targets against schema,
// compiles RHS expressions against the joined memTable, and evaluates per-row
// compiledUpdateOps before any mutations are applied.
func evalMultiUpdateOps(
	res *multiDMLJoinResult,
	assignments []Assignment,
	params []ParamValue,
	schema *collections.RowSchema,
) ([][]compiledUpdateOp, error) {
	rowCols := make([]*collections.RowColumnDef, len(assignments))
	compiledExprs := make([]*compiledMemExpr, len(assignments))
	vecParamIdx := make([]int, len(assignments))
	skipAssign := make([]bool, len(assignments))

	for i, a := range assignments {
		vecParamIdx[i] = -1
		if a.Column == "_id" {
			return nil, fmt.Errorf("%w: updating _id is not supported", ErrUnsupportedSQL)
		}
		if schema != nil {
			if dot := strings.IndexByte(a.Column, '.'); dot >= 0 {
				top := a.Column[:dot]
				sc, ok := rowSchemaColumnByName(schema, top)
				if !ok {
					return nil, fmt.Errorf("treedb/sql: unknown column %q for row_schema table", top)
				}
				if sc.PrimaryKey {
					return nil, fmt.Errorf("%w: updating PRIMARY KEY column %q is not supported", ErrUnsupportedSQL, top)
				}
				if sc.GeneratedExpr != "" {
					return nil, errGeneratedUpdateWrite(sc.Name)
				}
				if sc.Type != collections.RowColJSON || sc.ArrayElementType != "" {
					return nil, fmt.Errorf("treedb/sql: nested path %q only allowed on json columns", a.Column)
				}
			} else {
				sc, ok := rowSchemaColumnByName(schema, a.Column)
				if !ok {
					return nil, fmt.Errorf("treedb/sql: unknown column %q for row_schema table", a.Column)
				}
				if sc.PrimaryKey {
					return nil, fmt.Errorf("%w: updating PRIMARY KEY column %q is not supported", ErrUnsupportedSQL, a.Column)
				}
				if sc.GeneratedExpr != "" {
					if isDefaultKeywordExpr(a.Value) {
						skipAssign[i] = true
						continue
					}
					return nil, errGeneratedUpdateWrite(sc.Name)
				}
				scCopy := sc
				rowCols[i] = &scCopy
			}
		}

		if pe, ok := a.Value.(*ParamExpr); ok {
			if pe.Index < 0 || pe.Index >= len(params) {
				return nil, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, pe.Index+1)
			}
			if params[pe.Index].IsVec {
				if rowCols[i] != nil && rowCols[i].Type != collections.RowColFloat32Vector {
					return nil, fmt.Errorf("treedb/sql: vector parameter cannot be assigned to %s column %q", rowCols[i].Type, rowCols[i].Name)
				}
				vecParamIdx[i] = pe.Index
				continue
			}
		}

		resolvedVal, err := res.ec.resolveSubqueriesInExpr(a.Value, res.curScope, res.joinedTbl)
		if err != nil {
			return nil, err
		}
		ce, err := compileMemExpr(resolvedVal, res.joinedTbl, params)
		if err != nil {
			return nil, err
		}
		compiledExprs[i] = ce
	}

	allOps := make([][]compiledUpdateOp, 0, len(res.joinedTbl.rows))
	for _, row := range res.joinedTbl.rows {
		if err := res.ec.ctx.Err(); err != nil {
			return nil, err
		}
		rowOps := make([]compiledUpdateOp, 0, len(assignments))
		for i, a := range assignments {
			if skipAssign[i] {
				continue
			}
			op := compiledUpdateOp{
				Path:   a.Column,
				Kind:   updateOpSet,
				RowCol: rowCols[i],
			}
			if pIdx := vecParamIdx[i]; pIdx >= 0 {
				if params[pIdx].Vec == nil {
					op.Val = query.NullValue()
				} else {
					op.IsVec = true
					op.Vec = params[pIdx].Vec
					v, err := evalDMLExpr(a.Value, params)
					if err != nil {
						return nil, err
					}
					op.Val = v
				}
			} else {
				v, err := compiledExprs[i].eval(row)
				if err != nil {
					return nil, err
				}
				op.Val = v
			}
			if rowCols[i] != nil {
				if _, err := buildTemplateV1PatchForRowColumn(op); err != nil {
					return nil, err
				}
			}
			rowOps = append(rowOps, op)
		}
		allOps = append(allOps, rowOps)
	}
	return allOps, nil
}
