#include "postgres.h"
#include "access/stratnum.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_operator_d.h"
#include "catalog/pg_opfamily_d.h"
#include "catalog/pg_type_d.h"
#include "commands/defrem.h"
#include "commands/explain.h"
#include "executor/executor.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "optimizer/planmain.h"
#include "parser/parsetree.h"
#include "tcop/pquery.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/fmgrprotos.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/portal.h"
#include "utils/rel.h"
#include "pgfdw.h"
#include <limits.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
  int index_kind;
  int grouped;
  int num_specs;
  uint8_t spec_ops[IPC_AGG_MAX_SPECS];
  uint8_t spec_cols[IPC_AGG_MAX_SPECS];
  List *strategies;
  List *exprs;
  bool fetched;
  uint64_t agg_cursor;
  uint32_t pages_fetched;
  uint32_t num_groups;
  uint32_t pos;
  uint64_t total_rows_scanned;
  uint64_t total_groups_fetched;
  Datum *values;
  bool *isnull;
  void *staged_hold;
  MemoryContext resctx;
} TreeAggScan;

static uint32_t agg_u32(const unsigned char *p) {
  return ((uint32_t)p[0]) | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) |
         ((uint32_t)p[3] << 24);
}

static uint64_t agg_u64(const unsigned char *p) {
  return (uint64_t)agg_u32(p) | ((uint64_t)agg_u32(p + 4) << 32);
}

/* UB-free conversion of signed two's-complement 128-bit integer (hi, lo)
 * into a PostgreSQL Numeric datum allocated in CurrentMemoryContext. */
static Datum int128_to_numeric_datum(int64_t hi, uint64_t lo) {
  /* Fast path: fits directly in signed 64-bit int. */
  if ((hi == 0 && lo <= (uint64_t)INT64_MAX) ||
      (hi == -1 && lo >= (uint64_t)INT64_MIN)) {
    return DirectFunctionCall1(int8_numeric, Int64GetDatum((int64_t)lo));
  }

  bool neg = hi < 0;
  uint64_t mhi, mlo;
  if (!neg) {
    mhi = (uint64_t)hi;
    mlo = lo;
  } else {
    mlo = ~lo + 1ULL;
    mhi = ~(uint64_t)hi + (mlo == 0 ? 1ULL : 0ULL);
  }

  uint32_t w[4] = {(uint32_t)(mhi >> 32), (uint32_t)mhi,
                   (uint32_t)(mlo >> 32), (uint32_t)mlo};
  char rev[48];
  int pos = 0;
  while (w[0] | w[1] | w[2] | w[3]) {
    uint64_t rem = 0;
    for (int k = 0; k < 4; k++) {
      uint64_t cur = (rem << 32) | (uint64_t)w[k];
      w[k] = (uint32_t)(cur / 10ULL);
      rem = cur % 10ULL;
    }
    rev[pos++] = (char)('0' + rem);
  }
  if (pos == 0)
    rev[pos++] = '0';

  char buf[48];
  int out = 0;
  if (neg)
    buf[out++] = '-';
  while (pos > 0)
    buf[out++] = rev[--pos];
  buf[out] = '\0';

  return DirectFunctionCall3(numeric_in, CStringGetDatum(buf),
                             ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
}

static bool match_simple_col_var(const Node *node, Index relid, int *out_attno) {
  const Var *v;
  if (!IsA(node, Var))
    return false;
  v = (const Var *)node;
  if ((Index)v->varno != relid || v->varlevelsup != 0 || v->vartype != INT8OID ||
      !bms_is_empty(v->varnullingrels))
    return false;
  if (v->varattno != 1 && v->varattno != 2)
    return false;
  *out_attno = v->varattno;
  return true;
}

static bool is_bench_store_table(Oid reloid, bool col_notnull[2]) {
  ForeignTable *ft = GetForeignTable(reloid);
  ListCell *lc;
  const char *store = NULL;
  Relation rel;
  TupleDesc desc;
  static const Oid types[3] = {INT8OID, INT8OID, BYTEAOID};
  bool ok = true;

  foreach (lc, ft->options) {
    DefElem *d = lfirst(lc);
    if (strcmp(d->defname, "store") == 0)
      store = defGetString(d);
  }
  if (!store || strcmp(store, "bench") != 0)
    return false;

  rel = table_open(reloid, NoLock);
  desc = RelationGetDescr(rel);
  if (desc->natts != 3) {
    ok = false;
  } else {
    for (int j = 0; j < 3; j++) {
      Form_pg_attribute attr = TupleDescAttr(desc, j);
      if (attr->attisdropped || attr->atttypid != types[j]) {
        ok = false;
        break;
      }
    }
    if (ok) {
      col_notnull[0] = TupleDescAttr(desc, 0)->attnotnull;
      col_notnull[1] = TupleDescAttr(desc, 1)->attnotnull;
    }
  }
  table_close(rel, NoLock);
  return ok;
}

void t_add_foreign_upper_paths(PlannerInfo *root, UpperRelationKind stage,
                               RelOptInfo *input_rel, RelOptInfo *output_rel,
                               void *extra) {
  Query *parse = root->parse;
  GroupPathExtraData *gpextra = (GroupPathExtraData *)extra;
  RangeTblEntry *rte;
  bool col_notnull[2] = {false, false};
  int grouped = 0;
  Var *group_var = NULL;
  List *spec_ops = NIL;
  List *spec_cols = NIL;
  List *strategies = NIL;
  List *exprs = NIL;
  List *pathkeys = NIL;
  List *path_priv;
  ListCell *lc;
  bool uses_bucket = false;
  bool has_id_qual = false;
  bool has_bucket_qual = false;
  int index_kind;
  double out_rows;
  Cost startup_cost, total_cost;

  if (!input_rel || !output_rel)
    return;
  if (input_rel->reloptkind == RELOPT_BASEREL &&
      input_rel->rtekind == RTE_RELATION && input_rel->relid != 0 &&
      input_rel->lateral_relids == NULL) {
    RangeTblEntry *check_rte = planner_rt_fetch(input_rel->relid, root);
    if (check_rte->rtekind == RTE_RELATION &&
        check_rte->relkind == RELKIND_FOREIGN_TABLE &&
        t_rel_engine_oid(check_rte->relid) != TREE_ENGINE_KV) {
      col_add_upper_paths(root, stage, input_rel, output_rel, extra,
                          check_rte->relid);
      return;
    }
  }
  if (stage != UPPERREL_GROUP_AGG)
    return;
  if (input_rel->reloptkind != RELOPT_BASEREL ||
      input_rel->rtekind != RTE_RELATION || input_rel->relid == 0 ||
      input_rel->lateral_relids != NULL)
    return;
  if (parse->commandType != CMD_SELECT || parse->groupingSets != NIL ||
      parse->groupDistinct || parse->havingQual != NULL)
    return;
  if (gpextra && gpextra->havingQual != NULL)
    return;

  rte = planner_rt_fetch(input_rel->relid, root);
  if (rte->rtekind != RTE_RELATION || rte->tablesample != NULL)
    return;
  if (!is_bench_store_table(rte->relid, col_notnull))
    return;

  /* Check GROUP BY: either ungrouped or single-column GROUP BY bucket (attno 2). */
  if (parse->groupClause != NIL) {
    SortGroupClause *sgc;
    Node *gexpr;
    int gatt = 0;
    if (list_length(parse->groupClause) != 1)
      return;
    sgc = linitial_node(SortGroupClause, parse->groupClause);
    if (get_op_opfamily_strategy(sgc->eqop, INTEGER_BTREE_FAM_OID) !=
        BTEqualStrategyNumber)
      return;
    gexpr = get_sortgroupclause_expr(sgc, root->processed_tlist);
    if (!gexpr || !match_simple_col_var(gexpr, input_rel->relid, &gatt) ||
        gatt != 2)
      return;
    grouped = 1;
    group_var = (Var *)gexpr;
    uses_bucket = true;
  }

  /* Validate every expression in output_rel->reltarget->exprs. */
  if (!output_rel->reltarget || output_rel->reltarget->exprs == NIL)
    return;
  if (list_length(output_rel->reltarget->exprs) > IPC_AGG_MAX_SPECS)
    return;

  foreach (lc, output_rel->reltarget->exprs) {
    Node *expr = (Node *)lfirst(lc);
    if (IsA(expr, Var)) {
      int att = 0;
      if (!grouped || !match_simple_col_var(expr, input_rel->relid, &att) ||
          att != 2)
        return;
      spec_ops = lappend_int(spec_ops, IPC_AGG_OP_GROUP_KEY);
      spec_cols = lappend_int(spec_cols, IPC_AGG_COL_BUCKET);
      uses_bucket = true;
    } else if (IsA(expr, Aggref)) {
      Aggref *agg = (Aggref *)expr;
      int att = 0;
      int op_code;
      int col_code;

      if (agg->agglevelsup != 0 || agg->aggkind != AGGKIND_NORMAL ||
          agg->aggsplit != AGGSPLIT_SIMPLE || agg->aggvariadic ||
          agg->aggorder != NIL || agg->aggdistinct != NIL ||
          agg->aggfilter != NULL || agg->aggdirectargs != NIL)
        return;

      switch (agg->aggfnoid) {
      case F_COUNT_:
        if (!agg->aggstar || agg->args != NIL || agg->aggtype != INT8OID)
          return;
        op_code = IPC_AGG_OP_COUNT;
        col_code = IPC_AGG_COL_NONE;
        break;
      case F_COUNT_ANY: {
        TargetEntry *argtle;
        if (agg->aggstar || list_length(agg->args) != 1 ||
            agg->aggtype != INT8OID)
          return;
        argtle = linitial_node(TargetEntry, agg->args);
        if (argtle->resjunk ||
            !match_simple_col_var((Node *)argtle->expr, input_rel->relid, &att))
          return;
        if (!col_notnull[att - 1])
          return;
        op_code = IPC_AGG_OP_COUNT;
        col_code = att;
        break;
      }
      case F_SUM_INT8: {
        TargetEntry *argtle;
        if (agg->aggstar || list_length(agg->args) != 1 ||
            agg->aggtype != NUMERICOID)
          return;
        argtle = linitial_node(TargetEntry, agg->args);
        if (argtle->resjunk ||
            !match_simple_col_var((Node *)argtle->expr, input_rel->relid, &att))
          return;
        op_code = IPC_AGG_OP_SUM;
        col_code = att;
        break;
      }
      case F_MIN_INT8: {
        TargetEntry *argtle;
        if (agg->aggstar || list_length(agg->args) != 1 ||
            agg->aggtype != INT8OID)
          return;
        argtle = linitial_node(TargetEntry, agg->args);
        if (argtle->resjunk ||
            !match_simple_col_var((Node *)argtle->expr, input_rel->relid, &att))
          return;
        op_code = IPC_AGG_OP_MIN;
        col_code = att;
        break;
      }
      case F_MAX_INT8: {
        TargetEntry *argtle;
        if (agg->aggstar || list_length(agg->args) != 1 ||
            agg->aggtype != INT8OID)
          return;
        argtle = linitial_node(TargetEntry, agg->args);
        if (argtle->resjunk ||
            !match_simple_col_var((Node *)argtle->expr, input_rel->relid, &att))
          return;
        op_code = IPC_AGG_OP_MAX;
        col_code = att;
        break;
      }
      default:
        return;
      }

      if (col_code == IPC_AGG_COL_BUCKET)
        uses_bucket = true;
      spec_ops = lappend_int(spec_ops, op_code);
      spec_cols = lappend_int(spec_cols, col_code);
    } else {
      return;
    }
  }

  /* Every WHERE qual must be losslessly pushable (no residual quals). */
  foreach (lc, input_rel->baserestrictinfo) {
    RestrictInfo *ri = lfirst_node(RestrictInfo, lc);
    int strat = 0;
    Expr *rhs = NULL;
    int att;
    if (ri->pseudoconstant)
      return;
    att = t_key_qual(ri, input_rel->relid, &strat, &rhs);
    if (att == 0)
      return;
    if (att == 1)
      has_id_qual = true;
    else if (att == 2)
      has_bucket_qual = true;
    else
      return;
    strategies = lappend_int(strategies, strat);
    exprs = lappend(exprs, rhs);
  }

  /* Index eligibility rules:
   * - Never mix id and bucket quals in a single range aggregate.
   * - GROUP BY bucket: allow no WHERE or bucket quals only (fail closed on id
   *   quals so selective id ranges never regress into a full secondary scan).
   * - Ungrouped: id quals require primary index (no bucket aggs); otherwise
   *   use secondary (bucket, id) covering index (17B keys, 1B values). */
  if (has_id_qual && has_bucket_qual)
    return;
  if (grouped && has_id_qual)
    return;
  if (has_id_qual && uses_bucket)
    return;
  index_kind = has_id_qual ? 1 : 2;

  if (grouped)
    pathkeys = build_expression_pathkey(root, (Expr *)group_var,
                                        Int8LessOperator, input_rel->relids,
                                        false);

  out_rows = grouped ? Max(1.0, Min(128.0, input_rel->rows)) : 1.0;
  startup_cost = 1.0;
  total_cost = startup_cost + input_rel->rows * 0.005 + out_rows * 0.01;

  path_priv = list_make5(makeInteger(input_rel->relid), makeInteger(index_kind),
                         makeInteger(grouped), strategies, exprs);
  path_priv = lappend(path_priv, spec_ops);
  path_priv = lappend(path_priv, spec_cols);
  path_priv = lappend(path_priv, copyObject(output_rel->reltarget->exprs));

  add_path(output_rel,
           (Path *)create_foreign_upper_path(root, output_rel,
                                             output_rel->reltarget, out_rows,
                                             startup_cost, total_cost, pathkeys,
                                             NULL, NIL, path_priv));
}

ForeignScan *t_agg_plan(PlannerInfo *root, RelOptInfo *output_rel,
                        ForeignPath *best_path, List *tlist, Plan *outer) {
  List *priv = best_path->fdw_private;
  (void)root;
  (void)output_rel;
  Index base_rtindex = (Index)intVal(list_nth(priv, 0));
  int index_kind = intVal(list_nth(priv, 1));
  int grouped = intVal(list_nth(priv, 2));
  List *strategies = (List *)list_nth(priv, 3);
  List *exprs = (List *)list_nth(priv, 4);
  List *spec_ops = (List *)list_nth(priv, 5);
  List *spec_cols = (List *)list_nth(priv, 6);
  List *scan_exprs = (List *)list_nth(priv, 7);
  List *fdw_scan_tlist = NIL;
  List *plan_priv;
  ListCell *lc;
  AttrNumber resno = 1;
  ForeignScan *fs;

  foreach (lc, scan_exprs) {
    fdw_scan_tlist = lappend(fdw_scan_tlist,
                             makeTargetEntry((Expr *)lfirst(lc), resno++, NULL,
                                             false));
  }

  plan_priv = list_make5(makeInteger(base_rtindex), makeInteger(index_kind),
                         makeInteger(grouped), strategies, spec_ops);
  plan_priv = lappend(plan_priv, spec_cols);

  fs = make_foreignscan(tlist, NIL, 0, exprs, plan_priv, fdw_scan_tlist, NIL,
                        outer);
  fs->fs_relids = bms_make_singleton(base_rtindex);
  fs->fs_base_relids = bms_make_singleton(base_rtindex);
  return fs;
}

void t_agg_begin(ForeignScanState *node, int flags) {
  ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
  PlannedStmt *ps = node->ss.ps.state->es_plannedstmt;
  Index base_rtindex;
  RangeTblEntry *rte;
  Relation rel;
  bool oneshot_ok;
  TreeAggScan *a;
  List *spec_ops;
  List *spec_cols;
  ListCell *lc1, *lc2;
  if (flags & EXEC_FLAG_EXPLAIN_ONLY)
    return;
  t_check_estate(node->ss.ps.state);

  oneshot_ok =
      !ipc_nested_plan() && !IsTransactionBlock() && !t_has_active_txn() &&
      ActivePortal && list_length(ActivePortal->stmts) == 1 &&
      linitial(ActivePortal->stmts) == ps && t_plan_oneshot_eligible(ps, p) &&
      !getenv("FDWIPC_PIN_ALL");

  if (bms_num_members(p->fs_base_relids) == 1)
    base_rtindex = (Index)bms_singleton_member(p->fs_base_relids);
  else if (bms_num_members(p->fs_relids) == 1)
    base_rtindex = (Index)bms_singleton_member(p->fs_relids);
  else
    elog(ERROR, "TreeDB aggregate scan missing base relation RT index");
  rte = exec_rt_fetch(base_rtindex, node->ss.ps.state);
  rel = table_open(rte->relid, NoLock);
  PG_TRY();
  { t_store(rel, false, oneshot_ok); }
  PG_FINALLY();
  { table_close(rel, NoLock); }
  PG_END_TRY();

  a = palloc0(sizeof(*a));
  node->fdw_state = a;
  a->index_kind = intVal(list_nth(p->fdw_private, 1));
  a->grouped = intVal(list_nth(p->fdw_private, 2));
  a->strategies = (List *)list_nth(p->fdw_private, 3);
  spec_ops = (List *)list_nth(p->fdw_private, 4);
  spec_cols = (List *)list_nth(p->fdw_private, 5);
  a->num_specs = list_length(spec_ops);
  if (a->num_specs < 1 || a->num_specs > IPC_AGG_MAX_SPECS ||
      a->num_specs != list_length(spec_cols))
    elog(ERROR, "invalid TreeDB aggregate plan specs");

  int idx = 0;
  forboth(lc1, spec_ops, lc2, spec_cols) {
    a->spec_ops[idx] = (uint8_t)lfirst_int(lc1);
    a->spec_cols[idx] = (uint8_t)lfirst_int(lc2);
    idx++;
  }
  a->exprs = ExecInitExprList(p->fdw_exprs, &node->ss.ps);
  a->staged_hold = t_hold_staged_read(node->ss.ps.state->es_query_cxt);
  a->resctx = AllocSetContextCreate(node->ss.ps.state->es_query_cxt,
                                    "TreeDB agg result",
                                    ALLOCSET_DEFAULT_SIZES);
}

static void decode_agg_page(TreeAggScan *a, const unsigned char *body,
                            size_t body_len) {
  MemoryContext oldctx;

  a->pos = 0;
  a->num_groups = 0;
  a->values = NULL;
  a->isnull = NULL;
  MemoryContextReset(a->resctx);

  if (body_len < 12)
    elog(ERROR, "TreeDB aggregate response truncated");

  uint64_t rows_scanned = agg_u64(body);
  uint32_t num_groups = agg_u32(body + 8);
  size_t rec_bytes = 0;
  for (int i = 0; i < a->num_specs; i++)
    rec_bytes += (a->spec_ops[i] == IPC_AGG_OP_SUM) ? 17 : 9;

  if (rec_bytes > 0 &&
      (size_t)num_groups > (body_len - 12) / rec_bytes)
    elog(ERROR, "TreeDB aggregate response size mismatch");
  if (12 + (size_t)num_groups * rec_bytes != body_len)
    elog(ERROR, "TreeDB aggregate response trailing bytes");

  a->total_rows_scanned += rows_scanned;
  a->total_groups_fetched += num_groups;
  a->pages_fetched++;
  a->num_groups = num_groups;
  if (num_groups == 0)
    return;

  if ((size_t)num_groups > (SIZE_MAX / sizeof(Datum)) / (size_t)a->num_specs)
    elog(ERROR, "TreeDB aggregate result exceeds memory limit");

  oldctx = MemoryContextSwitchTo(a->resctx);
  size_t total_cells = (size_t)num_groups * (size_t)a->num_specs;
  a->values = palloc(sizeof(Datum) * total_cells);
  a->isnull = palloc(sizeof(bool) * total_cells);

  size_t off = 12;
  for (uint32_t g = 0; g < num_groups; g++) {
    size_t base = (size_t)g * (size_t)a->num_specs;
    for (int i = 0; i < a->num_specs; i++) {
      bool is_null = body[off] != 0;
      if (a->spec_ops[i] == IPC_AGG_OP_SUM) {
        int64_t shi = (int64_t)agg_u64(body + off + 1);
        uint64_t slo = agg_u64(body + off + 9);
        off += 17;
        a->isnull[base + i] = is_null;
        a->values[base + i] =
            is_null ? (Datum)0 : int128_to_numeric_datum(shi, slo);
      } else {
        int64_t val = (int64_t)agg_u64(body + off + 1);
        off += 9;
        a->isnull[base + i] = is_null;
        a->values[base + i] = is_null ? (Datum)0 : Int64GetDatum(val);
      }
    }
  }
  MemoryContextSwitchTo(oldctx);
}

static void fetch_agg_results(ForeignScanState *node, TreeAggScan *a) {
  int64_t lo = INT64_MIN, hi = INT64_MAX;
  MemoryContext oldctx;

  if (a->agg_cursor != 0) {
    ipc_agg_close(a->agg_cursor);
    a->agg_cursor = 0;
  }
  a->fetched = true;
  a->pages_fetched = 0;
  a->pos = 0;
  a->num_groups = 0;
  a->values = NULL;
  a->isnull = NULL;
  MemoryContextReset(a->resctx);

  if (!t_range_bounds(node, a->exprs, a->strategies, 0, &lo, &hi)) {
    /* Empty predicate range or NULL bound. */
    a->pages_fetched = 1;
    if (!a->grouped) {
      oldctx = MemoryContextSwitchTo(a->resctx);
      a->num_groups = 1;
      a->values = palloc0(sizeof(Datum) * (size_t)a->num_specs);
      a->isnull = palloc0(sizeof(bool) * (size_t)a->num_specs);
      for (int i = 0; i < a->num_specs; i++) {
        if (a->spec_ops[i] == IPC_AGG_OP_COUNT) {
          a->values[i] = Int64GetDatum(0);
          a->isnull[i] = false;
        } else {
          a->values[i] = (Datum)0;
          a->isnull[i] = true;
        }
      }
      MemoryContextSwitchTo(oldctx);
      a->total_groups_fetched += 1;
    }
    return;
  }

  const unsigned char *body = NULL;
  size_t body_len = 0;
  t_check(ipc_agg(a->index_kind, a->grouped, lo, hi, a->num_specs, a->spec_ops,
                  a->spec_cols, &a->agg_cursor, &body, &body_len),
          ERRCODE_FDW_ERROR);
  decode_agg_page(a, body, body_len);
}

static void fetch_agg_next_page(TreeAggScan *a) {
  const unsigned char *body = NULL;
  size_t body_len = 0;
  uint64_t next_cursor = 0;
  t_check(ipc_agg_next(a->agg_cursor, &next_cursor, &body, &body_len),
          ERRCODE_FDW_ERROR);
  a->agg_cursor = next_cursor;
  decode_agg_page(a, body, body_len);
}

TupleTableSlot *t_agg_next(ForeignScanState *node) {
  TreeAggScan *a = (TreeAggScan *)node->fdw_state;
  TupleTableSlot *out = node->ss.ss_ScanTupleSlot;
  t_check_estate(node->ss.ps.state);
  if (!a->fetched)
    fetch_agg_results(node, a);
  while (a->pos >= a->num_groups && a->agg_cursor != 0)
    fetch_agg_next_page(a);
  ExecClearTuple(out);
  if (a->pos >= a->num_groups)
    return out;
  size_t base = (size_t)a->pos * (size_t)a->num_specs;
  for (int i = 0; i < a->num_specs; i++) {
    out->tts_values[i] = a->values[base + i];
    out->tts_isnull[i] = a->isnull[base + i];
  }
  a->pos++;
  ExecStoreVirtualTuple(out);
  return out;
}

void t_agg_rescan(ForeignScanState *node) {
  TreeAggScan *a = (TreeAggScan *)node->fdw_state;
  if (!a)
    return;
  if (node->ss.ps.chgParam != NULL || a->agg_cursor != 0 ||
      a->pages_fetched > 1) {
    if (a->agg_cursor != 0) {
      ipc_agg_close(a->agg_cursor);
      a->agg_cursor = 0;
    }
    a->fetched = false;
    a->pages_fetched = 0;
    a->num_groups = 0;
    a->values = NULL;
    a->isnull = NULL;
    if (a->resctx)
      MemoryContextReset(a->resctx);
  }
  a->pos = 0;
}

void t_agg_end(ForeignScanState *node) {
  TreeAggScan *a = (TreeAggScan *)node->fdw_state;
  if (!a)
    return;
  if (a->agg_cursor != 0) {
    ipc_agg_close(a->agg_cursor);
    a->agg_cursor = 0;
  }
  t_drop_staged_read(a->staged_hold);
  a->staged_hold = NULL;
  if (a->resctx) {
    MemoryContextDelete(a->resctx);
    a->resctx = NULL;
  }
}

void t_agg_explain(ForeignScanState *node, ExplainState *es) {
  ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
  int index_kind = intVal(list_nth(p->fdw_private, 1));
  if (es->analyze && node->fdw_state) {
    TreeAggScan *a = (TreeAggScan *)node->fdw_state;
    ExplainPropertyUInteger("TreeDB groups fetched", NULL,
                            a->total_groups_fetched, es);
    ExplainPropertyUInteger("TreeDB rows scanned", NULL, a->total_rows_scanned,
                            es);
  }
  ExplainPropertyText("TreeDB engine", "kv", es);
  ExplainPropertyText("TreeDB route", "kv_agg", es);
  ExplainPropertyText(
      "TreeDB access",
      index_kind == 2 ? "secondary (bucket,id) B+tree aggregate pushdown"
                      : "primary B+tree aggregate pushdown",
      es);
  if (t_plan_oneshot_eligible(node->ss.ps.state->es_plannedstmt, p))
    ExplainPropertyText("TreeDB execution", "one-shot", es);
}
