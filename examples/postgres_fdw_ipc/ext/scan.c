#include "postgres.h"
#include "access/stratnum.h"
#include "access/xact.h"
#include "tcop/pquery.h"
#include "utils/portal.h"
extern bool ipc_nested_plan(void);
extern char *ipc_composite(int64_t, int64_t, int64_t, uint64_t *);
extern bool ipc_oneshot_hint;
#include "catalog/pg_opfamily_d.h"
#include "catalog/pg_type_d.h"
#include "commands/explain.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/pathnode.h"
#include "optimizer/planmain.h"
#include "optimizer/restrictinfo.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/tuplestore.h"
#include "pgfdw.h"

typedef struct {
  List *exprs, *strategies;
  int attr;
  bool started, spool, empty, point, point_done, committed;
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
static int key_qual(RestrictInfo *ri, Index rel, int *strat, Expr **rhs) {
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
  if (v->varno != rel || v->varlevelsup != 0 ||
      (v->varattno != 1 && v->varattno != 2) || v->vartype != INT8OID)
    return 0;
  if (exprType(r) != INT2OID && exprType(r) != INT4OID &&
      exprType(r) != INT8OID)
    return 0;
  *strat = s;
  *rhs = (Expr *)r;
  return v->varattno;
}

static int choose(RelOptInfo *r, List *clauses, List **rules, List **values) {
  ListCell *lc;
  int best = 0, n = 0;
  foreach (lc, clauses) {
    int s, rank, a;
    Expr *v;
    a = key_qual(lfirst(lc), r->relid, &s, &v);
    if (!a)
      continue;
    rank = (s == BTEqualStrategyNumber ? 4 : 0) + (a == 1 ? 2 : 1);
    if (rank > n) {
      n = rank;
      best = a;
    }
  }
  if (rules && values && best)
    foreach (lc, clauses) {
      int s;
      Expr *v;
      if (key_qual(lfirst(lc), r->relid, &s, &v) == best) {
        *rules = lappend_int(*rules, s);
        *values = lappend(*values, v);
      }
    }
  return best;
}

static void size_rel(PlannerInfo *root, RelOptInfo *r, Oid id) {
  /* Estimates only: this v1 does not open an exclusive store at plan time. */
  List *s = NIL, *v = NIL;
  int a = choose(r, r->baserestrictinfo, &s, &v);
  r->rows = a == 1 && list_member_int(s, BTEqualStrategyNumber)   ? 1
            : a == 2 && list_member_int(s, BTEqualStrategyNumber) ? 64
            : a                                                   ? 256
                                                                  : 10000;
}
static void paths(PlannerInfo *root, RelOptInfo *r, Oid id) {
  add_path(r, (Path *)create_foreignscan_path(
                  root, r, NULL, r->rows, 10, 10 + r->rows, NIL,
                  r->lateral_relids, NULL, NIL, NIL));
}
static ForeignScan *plan(PlannerInfo *root, RelOptInfo *r, Oid id,
                         ForeignPath *p, List *tlist, List *clauses,
                         Plan *outer) {
  List *s = NIL, *v = NIL;
  int a = choose(r, clauses, &s, &v);
  /* bucket equality provides the leading key. Carry the trailing id range too,
   * rather than transferring every primary row for the entire bucket. */
  if (a == 2 && list_member_int(s, BTEqualStrategyNumber)) {
    ListCell *cell;
    foreach (cell, clauses) {
      int st;
      Expr *rhs;
      if (key_qual(lfirst(cell), r->relid, &st, &rhs) == 1) {
        s = lappend_int(s, 10 + st);
        v = lappend(v, rhs);
      }
    }
  }
  return make_foreignscan(tlist, extract_actual_clauses(clauses, false),
                          r->relid, v, list_make2(makeInteger(a), s), NIL, NIL,
                          outer);
}
/* Allocate the PG datum in PG memory. A variable-width retry does not
 * advance the cursor. The last row width is a useful hint for range scans. */
static bool fetch_row(uint64_t cursor, bool point, bool committed, int64_t id,
                      size_t *hint, TupleTableSlot *slot) {
  size_t cap = *hint, n = 0;
  int present;
  int64_t bucket;
  bytea *b;
  ExecClearTuple(slot);
  b = (bytea *)palloc(VARHDRSZ + cap);
  for (;;) {
    char *err;
    if (point)
      err = t_point(id, committed, &present, &bucket, VARDATA(b), cap, &n);
    else
      err = t_next(cursor, &present, &id, &bucket, VARDATA(b), cap, &n);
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
  /* Limit speculative capacity for the next row after an oversized one. */
  *hint = Min(n, 4096);
  return true;
}

bool t_point_row(int64_t id, TupleTableSlot *slot) {
  size_t hint = 128;
  return fetch_row(0, true, false, id, &hint, slot);
}

static void begin(ForeignScanState *node, int flags) {
  ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
  TreeScan *s;
  if (flags & EXEC_FLAG_EXPLAIN_ONLY)
    return;
  t_check_estate(node->ss.ps.state);
  /* Prove a single result: root ForeignScan, ordinary three-column projections,
   * one integer PK equality, no subplans/joins/explicit transaction, no
   * nested expressions. All other SQL retains its transaction opening cut. */
  ListCell *tc;
  PlannedStmt *ps = node->ss.ps.state->es_plannedstmt;
  bool trivial =
      !ipc_nested_plan() && ActivePortal &&
      list_length(ActivePortal->stmts) == 1 &&
      linitial(ActivePortal->stmts) == ps && !IsTransactionBlock() &&
      ps->commandType == CMD_SELECT && ps->planTree == (Plan *)p &&
      !ps->subplans && !ps->hasModifyingCTE && list_length(ps->rtable) == 1 &&
      list_length(p->scan.plan.qual) == 1 &&
      intVal(linitial(p->fdw_private)) == 1 &&
      list_length(lsecond(p->fdw_private)) == 1 &&
      linitial_int((List *)lsecond(p->fdw_private)) == BTEqualStrategyNumber &&
      list_length(p->fdw_exprs) == 1;
  foreach (tc, p->scan.plan.targetlist) {
    TargetEntry *te = lfirst_node(TargetEntry, tc);
    if (!IsA(te->expr, Var))
      trivial = false;
  }
  if (trivial) {
    Node *rhs = linitial(p->fdw_exprs);
    if (!(IsA(rhs, Const) ||
          (IsA(rhs, Param) && ((Param *)rhs)->paramkind == PARAM_EXTERN)))
      trivial = false;
  }
  ipc_oneshot_hint = trivial && !getenv("FDWIPC_PIN_ALL");
  PG_TRY();
  { t_store(node->ss.ss_currentRelation, false); }
  PG_FINALLY();
  { ipc_oneshot_hint = false; }
  PG_END_TRY();
  s = palloc0(sizeof(*s));
  node->fdw_state = s;
  s->attr = intVal(linitial(p->fdw_private));
  s->strategies = lsecond(p->fdw_private);
  s->exprs = ExecInitExprList(p->fdw_exprs, &node->ss.ps);
  /* A COW transaction disallows mutation with an open iterator. Freeze each
   * modifying statement's source rows in a PG work_mem/spill tuplestore.
   * This also prevents a secondary key change revisiting the same row. */
  s->spool = node->ss.ps.state->es_plannedstmt->commandType != CMD_SELECT ||
             node->ss.ps.state->es_plannedstmt->hasModifyingCTE;
  if (!s->spool) {
    /* Pin the logical cut at declaration, not at the first row. The
     * store owner excludes committed changes throughout this SQL xact.
     * For a cursor that includes staged writes, reject new mutations
     * while it exists instead of claiming a separate private snapshot. */
    s->committed = false; /* one transaction-private cut, block mutation under
                             open portal */
    if (!s->committed)
      s->staged_hold = t_hold_staged_read(node->ss.ps.state->es_query_cxt);
  }
  s->payload_hint = 128;
}
static void start(ForeignScanState *node, TreeScan *s) {
  ListCell *c1, *c2;
  int64_t lo = INT64_MIN, hi = INT64_MAX, idlo = INT64_MIN, idhi = INT64_MAX;
  bool composite = false;
  bool empty = false;
  s->started = true;
  forboth(c1, s->exprs, c2, s->strategies) {
    ExprState *expr = lfirst(c1);
    bool null;
    Datum d =
        ExecEvalExprSwitchContext(expr, node->ss.ps.ps_ExprContext, &null);
    Oid t = exprType((Node *)expr->expr);
    int64_t x;
    if (null) {
      empty = true;
      break;
    }
    x = t == INT8OID   ? DatumGetInt64(d)
        : t == INT4OID ? DatumGetInt32(d)
                       : DatumGetInt16(d);
    int strategy = lfirst_int(c2);
    bool suffix = strategy > 10;
    int64_t *low = suffix ? &idlo : &lo, *high = suffix ? &idhi : &hi;
    if (suffix) {
      strategy -= 10;
      composite = true;
    }
    switch (strategy) {
    case BTLessStrategyNumber:
      if (x == INT64_MIN)
        empty = true;
      else
        *high = Min(*high, x - 1);
      break;
    case BTLessEqualStrategyNumber:
      *high = Min(*high, x);
      break;
    case BTEqualStrategyNumber:
      *low = Max(*low, x);
      *high = Min(*high, x);
      break;
    case BTGreaterEqualStrategyNumber:
      *low = Max(*low, x);
      break;
    case BTGreaterStrategyNumber:
      if (x == INT64_MAX)
        empty = true;
      else
        *low = Max(*low, x + 1);
      break;
    }
  }
  s->empty = empty || lo > hi || idlo > idhi;
  s->point = s->attr == 1 && lo == hi;
  s->point_done = false;
  s->point_id = lo;
  if (s->empty || s->point)
    return;
  if (composite && lo == hi)
    t_check(ipc_composite(lo, idlo, idhi, &s->cursor), ERRCODE_FDW_ERROR);
  else
    t_check(t_scan_open(s->attr == 2 ? 2 : 1, false, s->committed, lo, hi,
                        &s->cursor),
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
      present = fetch_row(s->cursor, false, s->committed, 0, &s->payload_hint,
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
    t_scan_close(s->cursor);
    s->cursor = 0;
  }
}
static TupleTableSlot *next(ForeignScanState *node) {
  TreeScan *s = node->fdw_state;
  TupleTableSlot *out = node->ss.ss_ScanTupleSlot;
  t_check_estate(node->ss.ps.state);
  if (!s->started)
    start(node, s);
  if (s->empty || (s->point && s->point_done))
    ExecClearTuple(out);
  else if (s->point) {
    s->point_done = true;
    if (fetch_row(0, true, s->committed, s->point_id, &s->payload_hint, out))
      s->visited++;
  } else if (s->rows) {
    ExecClearTuple(out);
    if (tuplestore_gettupleslot(s->rows, true, false, s->minimal))
      ExecCopySlot(out, s->minimal);
  } else if (fetch_row(s->cursor, false, s->committed, 0, &s->payload_hint,
                       out))
    s->visited++;
  return out;
}
static void reset_scan(ForeignScanState *node) {
  TreeScan *s = node->fdw_state;
  if (!s)
    return;
  if (s->cursor)
    t_scan_close(s->cursor);
  if (s->rows)
    tuplestore_end(s->rows);
  s->cursor = 0;
  s->rows = NULL;
  s->started = false;
}
static void end_scan(ForeignScanState *node) {
  TreeScan *s = node->fdw_state;
  reset_scan(node);
  if (s)
    t_drop_staged_read(s->staged_hold);
}
static void explain(ForeignScanState *node, ExplainState *es) {
  ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
  int a = intVal(linitial(p->fdw_private));
  List *rules = lsecond(p->fdw_private);
  if (es->analyze && node->fdw_state)
    ExplainPropertyUInteger("TreeDB rows fetched", NULL,
                            ((TreeScan *)node->fdw_state)->visited, es);
  ExplainPropertyText("TreeDB access",
                      a == 2
                          ? "secondary (bucket,id) B+tree range + primary fetch"
                      : a == 1 && list_member_int(rules, BTEqualStrategyNumber)
                          ? "primary key lookup"
                      : a == 1 ? "primary B+tree range"
                               : "full primary B+tree scan",
                      es);
}
void t_register_scans(FdwRoutine *r) {
  r->GetForeignRelSize = size_rel;
  r->GetForeignPaths = paths;
  r->GetForeignPlan = plan;
  r->BeginForeignScan = begin;
  r->IterateForeignScan = next;
  r->ReScanForeignScan = reset_scan;
  r->EndForeignScan = end_scan;
  r->ExplainForeignScan = explain;
}
