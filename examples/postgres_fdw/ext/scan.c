#include "postgres.h"
#include "access/stratnum.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_opfamily_d.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type_d.h"
#include "commands/explain.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/planmain.h"
#include "optimizer/restrictinfo.h"
#include "tcop/pquery.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/portal.h"
#include "utils/syscache.h"
#include "utils/tuplestore.h"
#include "pgfdw.h"

/* Persistent bounded point payload hint (128..8192 B) so >128 B point rows
 * avoid a second unpack + repalloc on every query. */
static size_t point_payload_hint = 128;

typedef struct {
  List *exprs, *strategies, *id_strategies;
  int attr;
  bool started, spool, empty, point, point_done, reverse, omit_payload,
      composite;
  uint8_t ran_route; /* 0=unrun, 1=kv_empty, 2=kv_point, 3=kv_scan */
  void *staged_hold;
  int64_t point_id;
  size_t payload_hint;
  uint64_t cursor;
  uint64_t visited;
  Tuplestorestate *rows;
  TupleTableSlot *minimal;
  MemoryContext rowctx;
} TreeScan;

/* Recognize only integer-btree predicates with constant/parameter RHS.
 * Retain all original PostgreSQL quals for executor recheck. */
int t_key_qual(RestrictInfo *ri, Index rel, int *strat, Expr **rhs) {
  OpExpr *op;
  Var *v;
  Node *r, *l;
  int s;
  if (!IsA(ri->clause, OpExpr))
    return 0;
  op = (OpExpr *)ri->clause;
  if (list_length(op->args) != 2)
    return 0;
  l = linitial(op->args);
  r = lsecond(op->args);
  s = get_op_opfamily_strategy(op->opno, INTEGER_BTREE_FAM_OID);
  if (s < 1 || s > 5)
    return 0;
  if (!IsA(l, Var) && IsA(r, Var)) {
    Node *tmp = l;
    l = r;
    r = tmp;
    s = 6 - s;
  }
  if (!IsA(l, Var) || !(IsA(r, Const) || IsA(r, Param)))
    return 0;
  v = (Var *)l;
  if ((Index)v->varno != rel || v->varlevelsup != 0 ||
      (v->varattno != 1 && v->varattno != 2) || v->vartype != INT8OID)
    return 0;
  if (exprType(r) != INT2OID && exprType(r) != INT4OID &&
      exprType(r) != INT8OID)
    return 0;
  *strat = s;
  *rhs = (Expr *)r;
  return v->varattno;
}

static int choose(RelOptInfo *r, List *clauses, List **rules, List **values,
                  int forced_attr) {
  ListCell *lc;
  int best = forced_attr, n = 0;
  if (!forced_attr) {
    foreach (lc, clauses) {
      int s, rank, a;
      Expr *v;
      a = t_key_qual(lfirst(lc), r->relid, &s, &v);
      if (!a)
        continue;
      rank = (s == BTEqualStrategyNumber ? 4 : 0) + (a == 1 ? 2 : 1);
      if (rank > n) {
        n = rank;
        best = a;
      }
    }
  }
  if (rules && values && best)
    foreach (lc, clauses) {
      int s;
      Expr *v;
      if (t_key_qual(lfirst(lc), r->relid, &s, &v) == best) {
        *rules = lappend_int(*rules, s);
        *values = lappend(*values, v);
      }
    }
  return best;
}

static void size_rel(PlannerInfo *root, RelOptInfo *r, Oid id) {
  if (t_rel_engine_oid(id) != TREE_ENGINE_KV) {
    col_get_rel_size(root, r, id);
    return;
  }
  (void)root;
  List *s = NIL, *v = NIL;
  int a = choose(r, r->baserestrictinfo, &s, &v, 0);
  r->rows = a == 1 && list_member_int(s, BTEqualStrategyNumber)   ? 1
            : a == 2 && list_member_int(s, BTEqualStrategyNumber) ? 64
            : a                                                   ? 256
                                                                  : 10000;
}

static bool matches_key(PathKey *key, RelOptInfo *r, int attr) {
  ListCell *lc;
  if (key->pk_opfamily != INTEGER_BTREE_FAM_OID ||
      (key->pk_strategy != BTLessStrategyNumber &&
       key->pk_strategy != BTGreaterStrategyNumber) ||
      key->pk_eclass->ec_has_volatile)
    return false;
  foreach (lc, key->pk_eclass->ec_members) {
    EquivalenceMember *m = lfirst_node(EquivalenceMember, lc);
    Var *v;
    if (!IsA(m->em_expr, Var) || !bms_equal(m->em_relids, r->relids))
      continue;
    v = (Var *)m->em_expr;
    if ((Index)v->varno == r->relid && v->varlevelsup == 0 && v->varattno == attr &&
        v->vartype == INT8OID && bms_is_empty(v->varnullingrels))
      return true;
  }
  return false;
}

/*
 * Signed bigint fields encode as order-preserving big-endian key segments.
 * Forward and reverse iterators preserve order. A secondary scan orders
 * (bucket, id); when bucket is fixed by an equality predicate, it also
 * directly satisfies ORDER BY id ASC/DESC!
 */
static List *native_pathkeys(PlannerInfo *root, RelOptInfo *r, int attr,
                             bool bucket_eq) {
  PathKey *first;
  if (root->query_pathkeys == NIL)
    return NIL;
  first = linitial_node(PathKey, root->query_pathkeys);
  if (matches_key(first, r, attr)) {
    if (attr == 2 && list_length(root->query_pathkeys) > 1) {
      PathKey *second = lsecond_node(PathKey, root->query_pathkeys);
      if (first->pk_strategy == second->pk_strategy &&
          matches_key(second, r, 1))
        return list_make2(first, second);
    }
    return list_make1(first);
  }
  if (attr == 2 && bucket_eq && matches_key(first, r, 1))
    return list_make1(first);
  return NIL;
}

static void paths(PlannerInfo *root, RelOptInfo *r, Oid id) {
  if (t_rel_engine_oid(id) != TREE_ENGINE_KV) {
    col_get_paths(root, r, id);
    return;
  }
  List *s = NIL, *v = NIL;
  int chosen = choose(r, r->baserestrictinfo, &s, &v, 0);
  int attr = chosen == 2 ? 2 : 1;
  bool bucket_eq = chosen == 2 && list_member_int(s, BTEqualStrategyNumber);
  List *order = native_pathkeys(root, r, attr, bucket_eq);
  List *priv = NIL;
  if (order) {
    PathKey *first = linitial_node(PathKey, order);
    priv = list_make2(makeInteger(attr),
                      makeInteger(first->pk_strategy == BTGreaterStrategyNumber));
  }
  add_path(r, (Path *)create_foreignscan_path(
                  root, r, NULL, r->rows, 10, 10 + r->rows, order,
                  r->lateral_relids, NULL, NIL, priv));
  /* If there are no pushed quals and query requests ORDER BY bucket[, id],
   * also advertise an ordered secondary-index path so PG can eliminate Sort. */
  if (chosen == 0 && !order) {
    List *sec_order = native_pathkeys(root, r, 2, false);
    if (sec_order) {
      PathKey *first = linitial_node(PathKey, sec_order);
      List *sec_priv =
          list_make2(makeInteger(2),
                     makeInteger(first->pk_strategy == BTGreaterStrategyNumber));
      add_path(r, (Path *)create_foreignscan_path(
                      root, r, NULL, r->rows, 10, 10 + r->rows, sec_order,
                      r->lateral_relids, NULL, NIL, sec_priv));
    }
  }
}

static bool is_physical_tlist(List *tlist, Index relid) {
  ListCell *lc;
  AttrNumber expected = 1;
  if (list_length(tlist) != 3)
    return false;
  foreach (lc, tlist) {
    TargetEntry *tle = lfirst_node(TargetEntry, lc);
    if (!IsA(tle->expr, Var))
      return false;
    Var *v = (Var *)tle->expr;
    if ((Index)v->varno != relid || v->varattno != expected)
      return false;
    expected++;
  }
  return true;
}

static ForeignScan *plan(PlannerInfo *root, RelOptInfo *r, Oid id,
                         ForeignPath *p, List *tlist, List *clauses,
                         Plan *outer) {
  if (p->path.parent->reloptkind == RELOPT_UPPER_REL) {
    if (col_is_upper_plan(p->fdw_private))
      return col_get_upper_plan(root, r, p, tlist, outer);
    return t_agg_plan(root, r, p, tlist, outer);
  }
  if (t_rel_engine_oid(id) != TREE_ENGINE_KV)
    return col_get_plan(root, r, id, p, tlist, clauses, outer);
  List *s = NIL, *v = NIL;
  /* Plan-time clauses can differ; an advertised order irrevocably fixes the
   * scan's index and direction. */
  int forced_attr = p->fdw_private ? intVal(linitial(p->fdw_private)) : 0;
  int reverse = p->fdw_private ? intVal(lsecond(p->fdw_private)) : 0;
  int a = choose(r, clauses, &s, &v, forced_attr);
  List *quals = extract_actual_clauses(clauses, false);
  bool omit_payload = false;
  List *id_strategies = NIL, *id_exprs = NIL;

  /* Bucket equality provides the leading key; carry any trailing id range too
   * so composite secondary scans seek directly to [bucket, idlo..idhi]. */
  if (a == 2) {
    choose(r, clauses, &id_strategies, &id_exprs, 1);
    v = list_concat(v, id_exprs);
  }

  /* Strictly exclude varattno == 0 (whole-row Var), payload column (attno 3),
   * unpushed payload quals, RETURNING, FOR UPDATE/SHARE, and DML targets. */
  if (root->parse->commandType == CMD_SELECT && !root->parse->hasModifyingCTE &&
      root->rowMarks == NIL) {
    Bitmapset *used = NULL;
    pull_varattnos((Node *)r->reltarget->exprs, r->relid, &used);
    pull_varattnos((Node *)p->path.pathtarget->exprs, r->relid, &used);
    if (!is_physical_tlist(tlist, r->relid))
      pull_varattnos((Node *)tlist, r->relid, &used);
    pull_varattnos((Node *)quals, r->relid, &used);
    omit_payload =
        !bms_is_member(InvalidAttrNumber - FirstLowInvalidHeapAttributeNumber,
                       used) &&
        !bms_is_member(3 - FirstLowInvalidHeapAttributeNumber, used);
    bms_free(used);
  }
  return make_foreignscan(
      tlist, quals, r->relid, v,
      list_make5(makeInteger(a), s, makeInteger(reverse),
                 makeInteger(omit_payload), id_strategies),
      NIL, NIL, outer);
}

static bool fetch_row(uint64_t cursor, bool point, bool omit_payload,
                      int64_t id, size_t *hint, TupleTableSlot *slot) {
  size_t n = 0;
  int present;
  int64_t bucket;
  ExecClearTuple(slot);

  if (omit_payload) {
    char *err = point ? ipc_point(id, true, &present, &bucket, NULL, 0, &n)
                      : ipc_next(cursor, &present, &id, &bucket, NULL, 0, &n);
    t_check(err, ERRCODE_FDW_ERROR);
    if (!present)
      return false;
    slot->tts_values[0] = Int64GetDatum(id);
    slot->tts_values[1] = Int64GetDatum(bucket);
    slot->tts_values[2] = (Datum)0;
    slot->tts_isnull[0] = false;
    slot->tts_isnull[1] = false;
    slot->tts_isnull[2] = true;
    ExecStoreVirtualTuple(slot);
    return true;
  }

  size_t cap = *hint;
  bytea *b = (bytea *)palloc(VARHDRSZ + cap);
  for (;;) {
    char *err = point ? ipc_point(id, false, &present, &bucket, VARDATA(b), cap,
                                  &n)
                      : ipc_next(cursor, &present, &id, &bucket, VARDATA(b),
                                 cap, &n);
    t_check(err, ERRCODE_FDW_ERROR);
    if (!present) {
      pfree(b);
      return false;
    }
    if (n <= cap)
      break;
    if (n > MaxAllocSize - VARHDRSZ)
      elog(ERROR, "TreeDB value exceeds a PostgreSQL datum");
    cap = n;
    b = (bytea *)repalloc(b, VARHDRSZ + cap);
  }
  SET_VARSIZE(b, VARHDRSZ + n);
  slot->tts_values[0] = Int64GetDatum(id);
  slot->tts_values[1] = Int64GetDatum(bucket);
  slot->tts_values[2] = PointerGetDatum(b);
  memset(slot->tts_isnull, false, 3 * sizeof(bool));
  ExecStoreVirtualTuple(slot);
  *hint = Max((size_t)128, Min(n, (size_t)8192));
  point_payload_hint = *hint;
  return true;
}

bool t_point_row(int64_t id, TupleTableSlot *slot) {
  size_t hint = point_payload_hint;
  return fetch_row(0, true, false, id, &hint, slot);
}

static bool exprs_external_only(List *exprs) {
  ListCell *lc;
  foreach (lc, exprs) {
    Node *rhs = lfirst(lc);
    if (!(IsA(rhs, Const) ||
          (IsA(rhs, Param) && ((Param *)rhs)->paramkind == PARAM_EXTERN)))
      return false;
  }
  return true;
}

/* Walk the entire PlannedStmt planTree and require every reachable plan node
 * to be a known single-child pipeline node (or the single target ForeignScan)
 * with zero STABLE or VOLATILE functions (only IMMUTABLE ops/casts/aggs). */
static bool agg_support_immutable(Oid fnoid) {
  return !OidIsValid(fnoid) || func_volatile(fnoid) == PROVOLATILE_IMMUTABLE;
}

static bool unsafe_agg_or_win_walker(Node *node, void *context) {
  if (node == NULL)
    return false;
  if (IsA(node, Aggref)) {
    const Aggref *aggref = (const Aggref *)node;
    HeapTuple tp = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(aggref->aggfnoid));
    Form_pg_aggregate aggform;
    bool ok;
    if (!HeapTupleIsValid(tp))
      return true;
    aggform = (Form_pg_aggregate)GETSTRUCT(tp);
    ok = agg_support_immutable(aggform->aggtransfn) &&
         agg_support_immutable(aggform->aggfinalfn) &&
         agg_support_immutable(aggform->aggcombinefn) &&
         agg_support_immutable(aggform->aggserialfn) &&
         agg_support_immutable(aggform->aggdeserialfn) &&
         agg_support_immutable(aggform->aggmtransfn) &&
         agg_support_immutable(aggform->aggminvtransfn) &&
         agg_support_immutable(aggform->aggmfinalfn);
    ReleaseSysCache(tp);
    if (!ok)
      return true;
  } else if (IsA(node, WindowFunc)) {
    const WindowFunc *wfunc = (const WindowFunc *)node;
    if (wfunc->winfnoid >= FirstNormalObjectId ||
        func_volatile(wfunc->winfnoid) != PROVOLATILE_IMMUTABLE)
      return true;
  }
  return expression_tree_walker(node, unsafe_agg_or_win_walker, context);
}

static bool plan_tree_oneshot_safe(const Plan *plan, const ForeignScan *target,
                                   bool *seen_target) {
  if (!plan)
    return true;
  if (plan->initPlan != NIL || plan->righttree != NULL)
    return false;
  if (contain_mutable_functions((Node *)plan->targetlist) ||
      contain_mutable_functions((Node *)plan->qual) ||
      unsafe_agg_or_win_walker((Node *)plan->targetlist, NULL) ||
      unsafe_agg_or_win_walker((Node *)plan->qual, NULL))
    return false;

  switch (nodeTag(plan)) {
  case T_ForeignScan: {
    const ForeignScan *fs = (const ForeignScan *)plan;
    if (fs != target || *seen_target || plan->lefttree != NULL)
      return false;
    if (contain_mutable_functions((Node *)fs->fdw_exprs) ||
        contain_mutable_functions((Node *)fs->fdw_scan_tlist) ||
        contain_mutable_functions((Node *)fs->fdw_recheck_quals))
      return false;
    *seen_target = true;
    return true;
  }
  case T_Sort:
  case T_IncrementalSort:
  case T_Group:
  case T_Unique:
  case T_Material:
  case T_ProjectSet:
    return plan_tree_oneshot_safe(plan->lefttree, target, seen_target);
  case T_Agg: {
    const Agg *agg = (const Agg *)plan;
    if (agg->chain != NIL)
      return false;
    return plan_tree_oneshot_safe(plan->lefttree, target, seen_target);
  }
  case T_Limit: {
    const Limit *lim = (const Limit *)plan;
    if (contain_mutable_functions(lim->limitOffset) ||
        contain_mutable_functions(lim->limitCount))
      return false;
    return plan_tree_oneshot_safe(plan->lefttree, target, seen_target);
  }
  case T_Result: {
    const Result *res = (const Result *)plan;
    if (contain_mutable_functions(res->resconstantqual))
      return false;
    return plan_tree_oneshot_safe(plan->lefttree, target, seen_target);
  }
  case T_WindowAgg: {
    const WindowAgg *wa = (const WindowAgg *)plan;
    if (contain_mutable_functions(wa->startOffset) ||
        contain_mutable_functions(wa->endOffset) ||
        contain_mutable_functions((Node *)wa->runCondition) ||
        contain_mutable_functions((Node *)wa->runConditionOrig))
      return false;
    return plan_tree_oneshot_safe(plan->lefttree, target, seen_target);
  }
  case T_SubqueryScan: {
    const SubqueryScan *sub = (const SubqueryScan *)plan;
    if (plan->lefttree != NULL)
      return false;
    return plan_tree_oneshot_safe(sub->subplan, target, seen_target);
  }
  default:
    return false;
  }
}

bool t_plan_oneshot_eligible(const PlannedStmt *ps,
                                  const ForeignScan *p) {
  bool seen_target = false;
  if (!ps || ps->commandType != CMD_SELECT || ps->hasModifyingCTE ||
      ps->rowMarks != NIL || ps->subplans != NIL ||
      list_length(ps->rtable) != 1 || !exprs_external_only(p->fdw_exprs))
    return false;
  return plan_tree_oneshot_safe(ps->planTree, p, &seen_target) && seen_target;
}

static void begin(ForeignScanState *node, int flags) {
  ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
  if (p->scan.scanrelid == 0) {
    if (col_is_upper_plan(p->fdw_private)) {
      col_begin_scan(node, flags);
      return;
    }
    t_agg_begin(node, flags);
    return;
  }
  if (col_is_base_plan(p->fdw_private)) {
    col_begin_scan(node, flags);
    return;
  }
  TreeScan *s;
  PlannedStmt *ps = node->ss.ps.state->es_plannedstmt;
  if (flags & EXEC_FLAG_EXPLAIN_ONLY)
    return;
  t_check_estate(node->ss.ps.state);

  /* Provably standalone autocommit read-only SELECT: eligible for 1-RTT
   * one-shot point ('G'/'H'), range ('r'/'h'), or composite secondary ('d'/'h')
   * without allocating a 184 KiB ConditionalTxn! */
  bool oneshot_ok =
      !ipc_nested_plan() && !IsTransactionBlock() && !t_has_active_txn() &&
      ActivePortal && list_length(ActivePortal->stmts) == 1 &&
      linitial(ActivePortal->stmts) == ps && t_plan_oneshot_eligible(ps, p) &&
      !getenv("FDWIPC_PIN_ALL");

  t_store(node->ss.ss_currentRelation, false, oneshot_ok);

  s = palloc0(sizeof(*s));
  node->fdw_state = s;
  s->attr = intVal(linitial(p->fdw_private));
  s->strategies = lsecond(p->fdw_private);
  s->reverse = intVal(lthird(p->fdw_private)) != 0;
  s->id_strategies = list_nth(p->fdw_private, 4);
  s->exprs = ExecInitExprList(p->fdw_exprs, &node->ss.ps);
  s->spool = ps->commandType != CMD_SELECT || ps->hasModifyingCTE;
  s->omit_payload = !s->spool && !node->ss.ps.state->es_epq_active &&
                    intVal(lfourth(p->fdw_private)) != 0;
  if (!s->spool)
    s->staged_hold = t_hold_staged_read(node->ss.ps.state->es_query_cxt);
  s->payload_hint = point_payload_hint;
}

bool t_range_bounds(ForeignScanState *node, List *exprs, List *strategies,
                    int offset, int64_t *lo, int64_t *hi) {
  ListCell *lc;
  bool empty = false;
  foreach (lc, strategies) {
    ExprState *expr = list_nth(exprs, offset++);
    bool null;
    Datum d =
        ExecEvalExprSwitchContext(expr, node->ss.ps.ps_ExprContext, &null);
    Oid t = exprType((Node *)expr->expr);
    int64_t x;
    if (null)
      return false;
    x = t == INT8OID   ? DatumGetInt64(d)
        : t == INT4OID ? DatumGetInt32(d)
                       : DatumGetInt16(d);
    switch (lfirst_int(lc)) {
    case BTLessStrategyNumber:
      if (x == INT64_MIN)
        empty = true;
      else
        *hi = Min(*hi, x - 1);
      break;
    case BTLessEqualStrategyNumber:
      *hi = Min(*hi, x);
      break;
    case BTEqualStrategyNumber:
      *lo = Max(*lo, x);
      *hi = Min(*hi, x);
      break;
    case BTGreaterEqualStrategyNumber:
      *lo = Max(*lo, x);
      break;
    case BTGreaterStrategyNumber:
      if (x == INT64_MAX)
        empty = true;
      else
        *lo = Max(*lo, x + 1);
      break;
    }
  }
  return !empty && *lo <= *hi;
}

static void start(ForeignScanState *node, TreeScan *s) {
  int64_t lo = INT64_MIN, hi = INT64_MAX, idlo = INT64_MIN, idhi = INT64_MAX;
  uint8_t sflags = (s->reverse ? IPC_SCAN_REVERSE : 0) |
                   (s->omit_payload ? IPC_SCAN_OMIT_PAYLOAD : 0);
  s->started = true;
  s->empty = !t_range_bounds(node, s->exprs, s->strategies, 0, &lo, &hi);
  s->composite = s->attr == 2 && !s->empty && lo == hi && s->id_strategies;
  if (s->composite)
    s->empty = !t_range_bounds(node, s->exprs, s->id_strategies,
                             list_length(s->strategies), &idlo, &idhi);
  s->point = !s->empty && s->attr == 1 && lo == hi;
  s->ran_route = s->empty ? 1 : (s->point ? 2 : 3);
  s->point_done = false;
  s->point_id = lo;
  if (s->empty || s->point)
    return;
  if (s->composite)
    t_check(ipc_composite_open(lo, idlo, idhi, sflags, &s->cursor),
            ERRCODE_FDW_ERROR);
  else
    t_check(ipc_scan_open(s->attr == 2 ? 2 : 1, lo, hi, sflags, &s->cursor),
            ERRCODE_FDW_ERROR);
  if (s->spool) {
    MemoryContext old = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
    if (!s->minimal) {
      s->minimal = ExecInitExtraTupleSlot(
          node->ss.ps.state, node->ss.ss_ScanTupleSlot->tts_tupleDescriptor,
          &TTSOpsMinimalTuple);
      s->rowctx =
          AllocSetContextCreate(node->ss.ps.state->es_query_cxt,
                                "TreeDB scan row", ALLOCSET_SMALL_SIZES);
    }
    s->rows = tuplestore_begin_heap(false, false, work_mem);
    for (;;) {
      bool present;
      MemoryContextSwitchTo(s->rowctx);
      present = fetch_row(s->cursor, false, false, 0, &s->payload_hint,
                          node->ss.ss_ScanTupleSlot);
      MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
      if (!present)
        break;
      s->visited++;
      tuplestore_puttupleslot(s->rows, node->ss.ss_ScanTupleSlot);
      ExecClearTuple(node->ss.ss_ScanTupleSlot);
      MemoryContextReset(s->rowctx);
      CHECK_FOR_INTERRUPTS();
    }
    MemoryContextSwitchTo(old);
    ipc_scan_close(s->cursor);
    s->cursor = 0;
  }
}

static TupleTableSlot *next(ForeignScanState *node) {
  ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
  if (p->scan.scanrelid == 0) {
    if (col_is_upper_plan(p->fdw_private))
      return col_iterate_scan(node);
    return t_agg_next(node);
  }
  if (col_is_base_plan(p->fdw_private))
    return col_iterate_scan(node);
  TreeScan *s = node->fdw_state;
  TupleTableSlot *out = node->ss.ss_ScanTupleSlot;
  t_check_estate(node->ss.ps.state);
  if (!s->started)
    start(node, s);
  if (s->empty || (s->point && s->point_done))
    ExecClearTuple(out);
  else if (s->point) {
    s->point_done = true;
    if (fetch_row(0, true, s->omit_payload, s->point_id, &s->payload_hint, out))
      s->visited++;
  } else if (s->rows) {
    ExecClearTuple(out);
    if (tuplestore_gettupleslot(s->rows, true, false, s->minimal))
      ExecCopySlot(out, s->minimal);
  } else if (fetch_row(s->cursor, false, s->omit_payload, 0, &s->payload_hint,
                       out))
    s->visited++;
  return out;
}

static void reset_scan(ForeignScanState *node) {
  ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
  if (p->scan.scanrelid == 0) {
    if (col_is_upper_plan(p->fdw_private)) {
      col_rescan(node);
      return;
    }
    t_agg_rescan(node);
    return;
  }
  if (col_is_base_plan(p->fdw_private)) {
    col_rescan(node);
    return;
  }
  TreeScan *s = node->fdw_state;
  if (!s)
    return;
  if (s->cursor)
    ipc_scan_close(s->cursor);
  if (s->rows)
    tuplestore_end(s->rows);
  s->cursor = 0;
  s->rows = NULL;
  s->started = false;
}

static void end_scan(ForeignScanState *node) {
  ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
  if (p->scan.scanrelid == 0) {
    if (col_is_upper_plan(p->fdw_private)) {
      col_end_scan(node);
      return;
    }
    t_agg_end(node);
    return;
  }
  if (col_is_base_plan(p->fdw_private)) {
    col_end_scan(node);
    return;
  }
  TreeScan *s = node->fdw_state;
  reset_scan(node);
  if (s)
    t_drop_staged_read(s->staged_hold);
}

static void explain(ForeignScanState *node, ExplainState *es) {
  ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
  if (p->scan.scanrelid == 0) {
    if (col_is_upper_plan(p->fdw_private)) {
      col_explain_scan(node, es);
      return;
    }
    t_agg_explain(node, es);
    return;
  }
  if (col_is_base_plan(p->fdw_private)) {
    col_explain_scan(node, es);
    return;
  }
  int a = intVal(linitial(p->fdw_private));
  List *rules = lsecond(p->fdw_private);
  bool reverse = intVal(lthird(p->fdw_private)) != 0;
  bool omit_payload = intVal(lfourth(p->fdw_private)) != 0;
  TreeScan *s = (TreeScan *)node->fdw_state;
  const char *route =
      (a == 1 && list_member_int(rules, BTEqualStrategyNumber)) ? "kv_point"
                                                                : "kv_scan";
  if (es->analyze && s) {
    ExplainPropertyUInteger("TreeDB rows fetched", NULL, s->visited, es);
    if (s->ran_route != 0) {
      route = s->ran_route == 1 ? "kv_empty"
            : s->ran_route == 2 ? "kv_point"
                                : "kv_scan";
    }
  }
  ExplainPropertyText("TreeDB engine", "kv", es);
  ExplainPropertyText("TreeDB route", route, es);
  ExplainPropertyText(
      "TreeDB access",
      a == 2 ? (omit_payload ? "secondary (bucket,id) B+tree covering scan"
                             : "secondary (bucket,id) B+tree range + primary fetch")
      : a == 1 && list_member_int(rules, BTEqualStrategyNumber)
          ? "primary key lookup"
      : a == 1 ? "primary B+tree range"
               : "full primary B+tree scan",
      es);
  if (reverse)
    ExplainPropertyText("TreeDB direction", "reverse", es);
  if (omit_payload)
    ExplainPropertyText("TreeDB projection", "omit_payload", es);
  if (t_plan_oneshot_eligible(node->ss.ps.state->es_plannedstmt, p))
    ExplainPropertyText("TreeDB execution", "one-shot", es);
}

void t_register_scans(FdwRoutine *r) {
  r->GetForeignRelSize = size_rel;
  r->GetForeignPaths = paths;
  r->GetForeignUpperPaths = t_add_foreign_upper_paths;
  r->GetForeignPlan = plan;
  r->BeginForeignScan = begin;
  r->IterateForeignScan = next;
  r->ReScanForeignScan = reset_scan;
  r->EndForeignScan = end_scan;
  r->ExplainForeignScan = explain;
}
