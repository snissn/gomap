#include "postgres.h"
#include "access/stratnum.h"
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

typedef struct
{
	List *exprs, *strategies;
	int attr;
	bool started, spool;
	uint64_t cursor;
	uint64_t visited;
	Tuplestorestate *rows;
	TupleTableSlot *minimal;
	MemoryContext rowctx;
} TreeScan;

/* Recognize only integer-btree predicates with constant/parameter RHS.
 * Retain all original PostgreSQL quals for executor recheck. */
static int key_qual(RestrictInfo *ri, Index rel, int *strat, Expr **rhs)
{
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
	if (!IsA(l, Var) && IsA(r, Var))
	{
		Node *tmp = l;
		l = r;
		r = tmp;
		s = 6 - s;
	}
	if (!IsA(l, Var) || !(IsA(r, Const) || IsA(r, Param)))
		return 0;
	v = (Var *)l;
	if (v->varno != rel || v->varlevelsup != 0 || (v->varattno != 1 && v->varattno != 2) ||
		v->vartype != INT8OID)
		return 0;
	if (exprType(r) != INT2OID && exprType(r) != INT4OID && exprType(r) != INT8OID)
		return 0;
	*strat = s;
	*rhs = (Expr *)r;
	return v->varattno;
}

static int choose(RelOptInfo *r, List *clauses, List **rules, List **values)
{
	ListCell *lc;
	int best = 0, n = 0;
	foreach (lc, clauses)
	{
		int s, rank, a;
		Expr *v;
		a = key_qual(lfirst(lc), r->relid, &s, &v);
		if (!a)
			continue;
		rank = (s == BTEqualStrategyNumber ? 4 : 0) + (a == 1 ? 2 : 1);
		if (rank > n)
		{
			n = rank;
			best = a;
		}
	}
	if (rules && values && best)
		foreach (lc, clauses)
		{
			int s;
			Expr *v;
			if (key_qual(lfirst(lc), r->relid, &s, &v) == best)
			{
				*rules = lappend_int(*rules, s);
				*values = lappend(*values, v);
			}
		}
	return best;
}

static void size_rel(PlannerInfo *root, RelOptInfo *r, Oid id)
{
	/* Estimates only: this v1 does not open an exclusive store at plan time. */
	List *s = NIL, *v = NIL;
	int a = choose(r, r->baserestrictinfo, &s, &v);
	r->rows = a == 1 && list_member_int(s, BTEqualStrategyNumber)	? 1
			  : a == 2 && list_member_int(s, BTEqualStrategyNumber) ? 64
			  : a													? 256
																	: 10000;
}
static void paths(PlannerInfo *root, RelOptInfo *r, Oid id)
{
	add_path(r, (Path *)create_foreignscan_path(root, r, NULL, r->rows, 10, 10 + r->rows, NIL,
												r->lateral_relids, NULL, NIL, NIL));
}
static ForeignScan *plan(PlannerInfo *root, RelOptInfo *r, Oid id, ForeignPath *p, List *tlist,
						 List *clauses, Plan *outer)
{
	List *s = NIL, *v = NIL;
	int a = choose(r, clauses, &s, &v);
	return make_foreignscan(tlist, extract_actual_clauses(clauses, false), r->relid, v,
							list_make2(makeInteger(a), s), NIL, NIL, outer);
}
bool t_row(uint64_t cursor, TupleTableSlot *slot)
{
	void *p;
	size_t n;
	int present;
	int64_t id, bucket;
	bytea *b;
	ExecClearTuple(slot);
	t_check(t_next(cursor, &present, &id, &bucket, &p, &n), ERRCODE_FDW_ERROR);
	if (!present)
		return false;
	if (n > MaxAllocSize - VARHDRSZ)
	{
		free(p);
		elog(ERROR, "TreeDB value exceeds a PostgreSQL datum");
	}
	/* No backend longjmp until the C-owned allocation has been released. */
	b = (bytea *)palloc_extended(VARHDRSZ + n, MCXT_ALLOC_NO_OOM);
	if (!b)
	{
		free(p);
		ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("TreeDB datum allocation failed")));
	}
	SET_VARSIZE(b, VARHDRSZ + n);
	if (n)
		memcpy(VARDATA(b), p, n);
	free(p);
	slot->tts_values[0] = Int64GetDatum(id);
	slot->tts_values[1] = Int64GetDatum(bucket);
	slot->tts_values[2] = PointerGetDatum(b);
	memset(slot->tts_isnull, false, 3 * sizeof(bool));
	ExecStoreVirtualTuple(slot);
	return true;
}
static void begin(ForeignScanState *node, int flags)
{
	ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
	TreeScan *s;
	if (flags & EXEC_FLAG_EXPLAIN_ONLY)
		return;
	t_check_estate(node->ss.ps.state);
	t_store(node->ss.ss_currentRelation, false);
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
	if (s->spool)
	{
		s->minimal = ExecInitExtraTupleSlot(
			node->ss.ps.state, node->ss.ss_ScanTupleSlot->tts_tupleDescriptor, &TTSOpsMinimalTuple);
		s->rowctx = AllocSetContextCreate(node->ss.ps.state->es_query_cxt, "TreeDB scan row",
										  ALLOCSET_SMALL_SIZES);
	}
}
static void start(ForeignScanState *node, TreeScan *s)
{
	ListCell *c1, *c2;
	int64_t lo = INT64_MIN, hi = INT64_MAX;
	bool empty = false;
	s->started = true;
	forboth(c1, s->exprs, c2, s->strategies)
	{
		ExprState *expr = lfirst(c1);
		bool null;
		Datum d = ExecEvalExprSwitchContext(expr, node->ss.ps.ps_ExprContext, &null);
		Oid t = exprType((Node *)expr->expr);
		int64_t x;
		if (null)
		{
			empty = true;
			break;
		}
		x = t == INT8OID ? DatumGetInt64(d) : t == INT4OID ? DatumGetInt32(d) : DatumGetInt16(d);
		switch (lfirst_int(c2))
		{
		case BTLessStrategyNumber:
			if (x == INT64_MIN)
				empty = true;
			else
				hi = Min(hi, x - 1);
			break;
		case BTLessEqualStrategyNumber:
			hi = Min(hi, x);
			break;
		case BTEqualStrategyNumber:
			lo = Max(lo, x);
			hi = Min(hi, x);
			break;
		case BTGreaterEqualStrategyNumber:
			lo = Max(lo, x);
			break;
		case BTGreaterStrategyNumber:
			if (x == INT64_MAX)
				empty = true;
			else
				lo = Max(lo, x + 1);
			break;
		}
	}
	t_check(t_scan_open(s->attr == 2 ? 2 : 1, empty, lo, hi, &s->cursor), ERRCODE_FDW_ERROR);
	if (s->spool)
	{
		MemoryContext old = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
		s->rows = tuplestore_begin_heap(false, false, work_mem);
		for (;;)
		{
			bool present;
			MemoryContextSwitchTo(s->rowctx);
			present = t_row(s->cursor, node->ss.ss_ScanTupleSlot);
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
static TupleTableSlot *next(ForeignScanState *node)
{
	TreeScan *s = node->fdw_state;
	TupleTableSlot *out = node->ss.ss_ScanTupleSlot;
	t_check_estate(node->ss.ps.state);
	if (!s->started)
		start(node, s);
	if (s->spool)
	{
		ExecClearTuple(out);
		if (tuplestore_gettupleslot(s->rows, true, false, s->minimal))
			ExecCopySlot(out, s->minimal);
	}
	else if (t_row(s->cursor, out))
		s->visited++;
	return out;
}
static void reset_scan(ForeignScanState *node)
{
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
static void explain(ForeignScanState *node, ExplainState *es)
{
	ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
	int a = intVal(linitial(p->fdw_private));
	List *rules = lsecond(p->fdw_private);
	if (es->analyze && node->fdw_state)
		ExplainPropertyUInteger("TreeDB rows fetched", NULL, ((TreeScan *)node->fdw_state)->visited,
								es);
	ExplainPropertyText("TreeDB access",
						a == 2 ? "secondary (bucket,id) B+tree range + primary fetch"
						: a == 1 && list_member_int(rules, BTEqualStrategyNumber)
							? "primary key lookup"
						: a == 1 ? "primary B+tree range"
								 : "full primary B+tree scan",
						es);
}
void t_register_scans(FdwRoutine *r)
{
	r->GetForeignRelSize = size_rel;
	r->GetForeignPaths = paths;
	r->GetForeignPlan = plan;
	r->BeginForeignScan = begin;
	r->IterateForeignScan = next;
	r->ReScanForeignScan = reset_scan;
	r->EndForeignScan = reset_scan;
	r->ExplainForeignScan = explain;
}
