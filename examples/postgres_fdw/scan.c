#include "postgres.h"
#include "access/stratnum.h"
#include "access/sysattr.h"
#include "catalog/pg_opfamily_d.h"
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
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/tuplestore.h"
#include "pgfdw.h"

#define TREE_SCAN_ROWS 128
#define TREE_SCAN_BYTES (64 * 1024)
#define TREE_SCAN_START 1024
#define TREE_SCAN_DEFAULT_WANT 32
#define TREE_POINT_HINT_MIN 128
#define TREE_POINT_HINT_MAX 8192

/* The bridge reserves one uncompressed header at each INTALIGN offset. */
StaticAssertDecl(VARHDRSZ == 4 && INTALIGN(1) == 4, "TreeDB scan bridge varlena layout");

typedef struct
{
	FdwScanRow rows[TREE_SCAN_ROWS];
	char *arena;
	size_t capacity, estimated_row;
	int next, count, want;
	bool eof, shared;
} TreeScanBatch;

/* Bounded backend-local point payload hint (128..8192 B) so repeated >128 B
 * point lookups succeed in a single cgo + TreeDB call without repalloc retries. */
static size_t backend_point_hint = TREE_POINT_HINT_MIN;

/* Single backend-local reusable scan batch/arena; concurrent scans (joins,
 * cursors) fall back to es_query_cxt. A MemoryContextCallback guarantees
 * release even across elog(ERROR) siglongjmp unwinds. */
static TreeScanBatch shared_batch;
static bool shared_batch_busy;

typedef struct
{
	List *exprs, *strategies, *id_strategies;
	int attr, initial_want;
	bool started, spool, empty, point, point_done, committed, reverse, omit_payload, composite;
	void *staged_hold;
	bool *shared_hold;
	int64_t point_id;
	size_t payload_hint;
	uint64_t cursor;
	uint64_t visited, batches, prefetched, arena_bytes;
	Tuplestorestate *rows;
	TupleTableSlot *minimal;
	TreeScanBatch *batch;
} TreeScan;

static void release_shared_batch(void *arg)
{
	bool *held = arg;
	if (held && *held)
	{
		*held = false;
		if (shared_batch.arena && shared_batch.capacity > TREE_SCAN_BYTES)
		{
			pfree(shared_batch.arena);
			shared_batch.arena = NULL;
			shared_batch.capacity = 0;
		}
		shared_batch_busy = false;
	}
}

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

static int choose(RelOptInfo *r, List *clauses, List **rules, List **values, int forced_attr)
{
	ListCell *lc;
	int best = 0, n = 0;
	foreach (lc, clauses)
	{
		int s, rank, a;
		Expr *v;
		a = key_qual(lfirst(lc), r->relid, &s, &v);
		if (!a || (forced_attr && a != forced_attr))
			continue;
		rank = (s == BTEqualStrategyNumber ? 4 : 0) + (a == 1 ? 2 : 1);
		if (rank > n)
		{
			n = rank;
			best = a;
		}
	}
	if (forced_attr)
		best = forced_attr;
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
	int a = choose(r, r->baserestrictinfo, &s, &v, 0);
	r->rows = a == 1 && list_member_int(s, BTEqualStrategyNumber)	? 1
			  : a == 2 && list_member_int(s, BTEqualStrategyNumber) ? 64
			  : a													? 256
																	: 10000;
}
static bool matches_key(PathKey *key, RelOptInfo *r, int attr)
{
	ListCell *lc;
	if (key->pk_opfamily != INTEGER_BTREE_FAM_OID ||
		(key->pk_strategy != BTLessStrategyNumber && key->pk_strategy != BTGreaterStrategyNumber) ||
		key->pk_eclass->ec_has_volatile)
		return false;
	foreach (lc, key->pk_eclass->ec_members)
	{
		EquivalenceMember *m = lfirst_node(EquivalenceMember, lc);
		Var *v;
		if (!IsA(m->em_expr, Var) || !bms_equal(m->em_relids, r->relids))
			continue;
		v = (Var *)m->em_expr;
		if (v->varno == r->relid && v->varlevelsup == 0 && v->varattno == attr &&
			v->vartype == INT8OID && bms_is_empty(v->varnullingrels))
			return true;
	}
	return false;
}

/*
 * Signed bigint fields encode as order-preserving big-endian key segments.
 * Committed and staged native iterators support both directions; rechecks
 * and the DML spool preserve their order and keys cannot be NULL. A secondary
 * scan orders (bucket,id), never id globally, except when a single-bucket
 * equality predicate (bucket_eq) fixes bucket so the secondary scan is also
 * ordered by id alone. Advertise only the recognized leading prefix (and no
 * computed key or mixed relative direction).
 */
static List *native_pathkeys(PlannerInfo *root, RelOptInfo *r, int attr, bool bucket_eq)
{
	PathKey *first;
	if (root->query_pathkeys == NIL)
		return NIL;
	first = linitial_node(PathKey, root->query_pathkeys);
	if (attr == 2 && bucket_eq && matches_key(first, r, 1))
		return list_make1(first);
	if (!matches_key(first, r, attr))
		return NIL;
	if (attr == 2 && list_length(root->query_pathkeys) > 1)
	{
		PathKey *second = lsecond_node(PathKey, root->query_pathkeys);
		if (first->pk_strategy == second->pk_strategy && matches_key(second, r, 1))
			return list_make2(first, second);
	}
	return list_make1(first);
}

static void paths(PlannerInfo *root, RelOptInfo *r, Oid id)
{
	List *rules = NIL, *vals = NIL;
	int chosen = choose(r, r->baserestrictinfo, &rules, &vals, 0);
	int attr = chosen == 2 ? 2 : 1;
	bool bucket_eq = attr == 2 && list_member_int(rules, BTEqualStrategyNumber);
	List *order = native_pathkeys(root, r, attr, bucket_eq);
	List *priv = NIL;
	if (order)
	{
		PathKey *first = linitial_node(PathKey, order);
		priv = list_make2(makeInteger(attr),
						  makeInteger(first->pk_strategy == BTGreaterStrategyNumber));
	}
	add_path(r, (Path *)create_foreignscan_path(root, r, NULL, r->rows, 10, 10 + r->rows, order,
												r->lateral_relids, NULL, NIL, priv));
}
static ForeignScan *plan(PlannerInfo *root, RelOptInfo *r, Oid id, ForeignPath *p, List *tlist,
						 List *clauses, Plan *outer)
{
	List *s = NIL, *v = NIL;
	/* Plan-time clauses can differ; the advertised order irrevocably
	 * fixes the scan's index and direction. */
	int attr = p->fdw_private ? intVal(linitial(p->fdw_private)) : 0;
	int reverse = p->fdw_private ? intVal(lsecond(p->fdw_private)) : 0;
	int a = choose(r, clauses, &s, &v, attr);
	List *quals = extract_actual_clauses(clauses, false);
	bool omit_payload = false;
	bool single_row_start = root->parse->limitCount != NULL || root->tuple_fraction > 0.0;
	List *id_strategies = NIL, *id_exprs = NIL;
	List *fdw_private;

	/* The extra ID qualifiers become a composite bound only if the bucket
	 * predicates resolve to one actual value. All quals remain local too. */
	if (a == 2)
	{
		choose(r, clauses, &id_strategies, &id_exprs, 1);
		v = list_concat(v, id_exprs);
	}

	/*
	 * Like ordinary column projection, the upper plan's relation target
	 * plus chosen path target and retained local quals are the columns
	 * needed from this base relation. A whole-row Var demands every
	 * column. Modifying commands/row marks do not use this shortcut.
	 */
	if (root->parse->commandType == CMD_SELECT && !root->parse->hasModifyingCTE &&
		root->rowMarks == NIL)
	{
		Bitmapset *used = NULL;
		pull_varattnos((Node *)r->reltarget->exprs, r->relid, &used);
		/* create_scan_plan may pass a synthetic full physical tlist
		 * even when upper nodes never need those attributes. */
		pull_varattnos((Node *)p->path.pathtarget->exprs, r->relid, &used);
		pull_varattnos((Node *)quals, r->relid, &used);
		omit_payload =
			!bms_is_member(InvalidAttrNumber - FirstLowInvalidHeapAttributeNumber, used) &&
			!bms_is_member(3 - FirstLowInvalidHeapAttributeNumber, used);
		bms_free(used);
	}
	fdw_private = list_make5(makeInteger(a), s, makeInteger(reverse), makeInteger(omit_payload),
							 id_strategies);
	fdw_private = lappend(fdw_private, makeInteger(single_row_start));
	return make_foreignscan(tlist, quals, r->relid, v, fdw_private, NIL, NIL, outer);
}
/* The key lookup stays a direct call, with no iterator or scan arena. */
static bool fetch_point(bool committed, int64_t id, size_t *hint, TupleTableSlot *slot)
{
	size_t cap = *hint, n = 0;
	int present;
	int64_t bucket;
	bytea *b;
	ExecClearTuple(slot);
	b = (bytea *)palloc(VARHDRSZ + cap);
	for (;;)
	{
		t_check(t_point(id, committed, &present, &bucket, VARDATA(b), cap, &n), ERRCODE_FDW_ERROR);
		if (!present)
		{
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
	/* Adapt point buffer hint (bounded to 128..8192 B) across statements. */
	*hint = Max((size_t)TREE_POINT_HINT_MIN, Min(n, (size_t)TREE_POINT_HINT_MAX));
	backend_point_hint = *hint;
	return true;
}

bool t_point_row(int64_t id, TupleTableSlot *slot)
{
	size_t hint = backend_point_hint;
	return fetch_point(false, id, &hint, slot);
}

/* All slots borrowing this arena were cleared before it needs resizing.
 * Allocate fresh storage instead of repalloc copying dead result bytes. */
static void size_arena(ForeignScanState *node, TreeScan *s, size_t capacity)
{
	TreeScanBatch *b = s->batch;
	MemoryContext ctx = b->shared ? TopMemoryContext : node->ss.ps.state->es_query_cxt;
	if (b->arena)
	{
		pfree(b->arena);
		b->arena = NULL;
		b->capacity = 0;
	}
	b->arena = MemoryContextAlloc(ctx, capacity);
	b->capacity = capacity;
	s->arena_bytes += capacity;
}

/*
 * Refill only after the executor has consumed the previous virtual slot.
 * PostgreSQL materializes a by-reference datum if an upper node needs it
 * beyond that slot lifetime. Here it points to its final bytea representation
 * in the arena, without an FDW-side second copy or per-row allocation.
 */
static bool fetch_batch(ForeignScanState *node, TreeScan *s, TupleTableSlot *slot)
{
	TreeScanBatch *b = s->batch;
	FdwScanRow *row;
	bytea *datum;

	ExecClearTuple(slot);
	if (!b)
	{
		MemoryContext ctx = node->ss.ps.state->es_query_cxt;
		if (!shared_batch_busy)
		{
			bool *held = MemoryContextAlloc(ctx, sizeof(*held));
			MemoryContextCallback *cb = MemoryContextAlloc(ctx, sizeof(*cb));
			*held = true;
			cb->func = release_shared_batch;
			cb->arg = held;
			MemoryContextRegisterResetCallback(ctx, cb);
			shared_batch_busy = true;
			s->shared_hold = held;
			b = &shared_batch;
			b->shared = true;
			b->next = b->count = 0;
			b->eof = false;
			b->want = s->initial_want;
			b->estimated_row = 132;
			s->batch = b;
			if (!s->omit_payload && b->capacity < TREE_SCAN_BYTES)
				size_arena(node, s, TREE_SCAN_BYTES);
		}
		else
		{
			s->batch = b = MemoryContextAllocZero(ctx, sizeof(*b));
			b->want = s->initial_want;
			b->estimated_row = 132;
			if (!s->omit_payload)
				size_arena(node, s,
						   s->initial_want > 1 ? (size_t)TREE_SCAN_BYTES : (size_t)TREE_SCAN_START);
		}
	}
	if (b->next == b->count)
	{
		size_t need = 0;
		int eof = 0;
		size_t target =
			Min((size_t)TREE_SCAN_BYTES, Max((size_t)TREE_SCAN_START, b->want * b->estimated_row));
		if (b->eof)
			return false;
		/* A giant tuple temporarily gets its own sizing retry. Shrink back at
		 * the next refill; the normal chunk is bounded regardless of payload size. */
		if (!s->omit_payload && (b->capacity < target || b->capacity > TREE_SCAN_BYTES))
			size_arena(node, s, target);
		b->next = 0;
		CHECK_FOR_INTERRUPTS();
		s->batches++;
		t_check(t_next_batch(s->cursor, !s->omit_payload, b->rows, b->want, b->arena, b->capacity,
							 &b->count, &need, &eof),
				ERRCODE_FDW_ERROR);
		if (need > 0)
		{
			if (need > MaxAllocSize || need <= b->capacity || b->count != 0)
				elog(ERROR, "invalid TreeDB scan batch sizing");
			size_arena(node, s, need);
			CHECK_FOR_INTERRUPTS();
			s->batches++;
			t_check(t_next_batch(s->cursor, true, b->rows, 1, b->arena, b->capacity, &b->count,
								 &need, &eof),
					ERRCODE_FDW_ERROR);
			if (need || b->count != 1)
				elog(ERROR, "invalid TreeDB scan batch retry");
		}
		if (eof)
			b->eof = true;
		if (b->count == 0)
		{
			b->eof = true;
			return false;
		}
		/* Estimate the next refill from bytes actually returned. A little
		 * slack handles modest variation; retain the largest normal arena
		 * on this scan so mixed payload sizes do not create resize churn. */
		if (!s->omit_payload && b->capacity <= TREE_SCAN_BYTES)
		{
			FdwScanRow *last = &b->rows[b->count - 1];
			size_t bytes = last->off + INTALIGN(VARHDRSZ + last->len);
			size_t avg = (bytes + b->count - 1) / b->count;
			b->estimated_row = Min((size_t)TREE_SCAN_BYTES, avg + avg / 8);
		}
		s->prefetched += b->count;
		b->want = b->want == 1 ? 8 : b->want == 8 ? 32 : TREE_SCAN_ROWS;
	}
	row = &b->rows[b->next++];
	slot->tts_values[0] = Int64GetDatum(row->id);
	slot->tts_values[1] = Int64GetDatum(row->bucket);
	slot->tts_isnull[0] = slot->tts_isnull[1] = false;
	slot->tts_isnull[2] = s->omit_payload;
	if (s->omit_payload)
		slot->tts_values[2] = (Datum)0;
	else
	{
		datum = (bytea *)(b->arena + row->off);
		SET_VARSIZE(datum, VARHDRSZ + row->len);
		slot->tts_values[2] = PointerGetDatum(datum);
	}
	ExecStoreVirtualTuple(slot);
	return true;
}

static void begin(ForeignScanState *node, int flags)
{
	ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
	TreeScan *s;
	bool spool;
	if (flags & EXEC_FLAG_EXPLAIN_ONLY)
		return;
	t_check_estate(node->ss.ps.state);
	t_check_read_cut(node->ss.ps.state->es_snapshot);
	/* A COW transaction disallows mutation with an open iterator. Freeze each
	 * modifying statement's source rows in a PG work_mem/spill tuplestore.
	 * This also prevents a secondary key change revisiting the same row. */
	spool = node->ss.ps.state->es_plannedstmt->commandType != CMD_SELECT ||
			node->ss.ps.state->es_plannedstmt->hasModifyingCTE;
	t_store(node->ss.ss_currentRelation, false, !spool && !node->ss.ps.state->es_epq_active);
	s = palloc0(sizeof(*s));
	node->fdw_state = s;
	s->attr = intVal(linitial(p->fdw_private));
	s->strategies = lsecond(p->fdw_private);
	s->id_strategies = list_nth(p->fdw_private, 4);
	s->reverse = intVal(lthird(p->fdw_private)) != 0;
	s->initial_want = intVal(list_nth(p->fdw_private, 5)) ? 1 : TREE_SCAN_DEFAULT_WANT;
	s->exprs = ExecInitExprList(p->fdw_exprs, &node->ss.ps);
	s->spool = spool;
	s->omit_payload =
		!s->spool && !node->ss.ps.state->es_epq_active && intVal(lfourth(p->fdw_private));
	if (!s->spool)
	{
		/* Pin the logical cut at declaration, not at the first row. The
		 * store owner excludes committed changes throughout this SQL xact.
		 * For a cursor that includes staged writes, reject new mutations
		 * while it exists instead of claiming a separate private snapshot. */
		s->committed = !t_has_writer();
		if (!s->committed)
			s->staged_hold = t_hold_staged_read(node->ss.ps.state->es_query_cxt);
	}
	s->payload_hint = backend_point_hint;
}
static bool range_bounds(ForeignScanState *node, TreeScan *s, List *strategies, int offset,
						 int64_t *lo, int64_t *hi)
{
	ListCell *lc;
	bool empty = false;
	foreach (lc, strategies)
	{
		ExprState *expr = list_nth(s->exprs, offset++);
		bool null;
		Datum d = ExecEvalExprSwitchContext(expr, node->ss.ps.ps_ExprContext, &null);
		Oid t = exprType((Node *)expr->expr);
		int64_t x;
		if (null)
			return false;
		x = t == INT8OID ? DatumGetInt64(d) : t == INT4OID ? DatumGetInt32(d) : DatumGetInt16(d);
		switch (lfirst_int(lc))
		{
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

static void start(ForeignScanState *node, TreeScan *s)
{
	int64_t lo = INT64_MIN, hi = INT64_MAX;
	int64_t idlo = INT64_MIN, idhi = INT64_MAX;
	s->started = true;
	s->empty = !range_bounds(node, s, s->strategies, 0, &lo, &hi);
	s->composite = s->attr == 2 && !s->empty && lo == hi && s->id_strategies;
	if (s->composite)
		s->empty =
			!range_bounds(node, s, s->id_strategies, list_length(s->strategies), &idlo, &idhi);
	s->point = s->attr == 1 && lo == hi;
	s->point_done = false;
	s->point_id = lo;
	if (s->empty || s->point)
		return;
	t_check(t_scan_open(s->attr == 2 ? 2 : 1, s->reverse, s->committed, lo, hi, s->composite, idlo,
						idhi, &s->cursor),
			ERRCODE_FDW_ERROR);
	t_note_cursor_open();
	if (s->spool)
	{
		MemoryContext old = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
		if (!s->minimal)
		{
			s->minimal = ExecInitExtraTupleSlot(node->ss.ps.state,
												node->ss.ss_ScanTupleSlot->tts_tupleDescriptor,
												&TTSOpsMinimalTuple);
		}
		s->rows = tuplestore_begin_heap(false, false, work_mem);
		for (;;)
		{
			bool present;
			present = fetch_batch(node, s, node->ss.ss_ScanTupleSlot);
			if (!present)
				break;
			s->visited++;
			tuplestore_puttupleslot(s->rows, node->ss.ss_ScanTupleSlot);
			ExecClearTuple(node->ss.ss_ScanTupleSlot);
			CHECK_FOR_INTERRUPTS();
		}
		MemoryContextSwitchTo(old);
		t_scan_close(s->cursor);
		t_note_cursor_close();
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
	if (s->empty || (s->point && s->point_done))
		ExecClearTuple(out);
	else if (s->point)
	{
		s->point_done = true;
		if (fetch_point(s->committed, s->point_id, &s->payload_hint, out))
			s->visited++;
	}
	else if (s->rows)
	{
		ExecClearTuple(out);
		if (tuplestore_gettupleslot(s->rows, true, false, s->minimal))
			ExecCopySlot(out, s->minimal);
	}
	else if (fetch_batch(node, s, out))
		s->visited++;
	return out;
}
static void reset_scan(ForeignScanState *node)
{
	TreeScan *s = node->fdw_state;
	if (!s)
		return;
	if (s->cursor)
	{
		t_scan_close(s->cursor);
		t_note_cursor_close();
	}
	if (s->rows)
		tuplestore_end(s->rows);
	s->cursor = 0;
	s->rows = NULL;
	s->started = false;
	if (s->batch)
	{
		s->batch->next = s->batch->count = 0;
		s->batch->want = s->initial_want;
		s->batch->eof = false;
	}
}
static void end_scan(ForeignScanState *node)
{
	TreeScan *s = node->fdw_state;
	reset_scan(node);
	if (s)
	{
		release_shared_batch(s->shared_hold);
		s->batch = NULL;
		s->shared_hold = NULL;
		t_drop_staged_read(s->staged_hold);
	}
}
static void explain(ForeignScanState *node, ExplainState *es)
{
	ForeignScan *p = (ForeignScan *)node->ss.ps.plan;
	int a = intVal(linitial(p->fdw_private));
	List *rules = lsecond(p->fdw_private);
	bool omit = intVal(lfourth(p->fdw_private)) != 0;
	if (es->analyze && node->fdw_state)
	{
		TreeScan *s = node->fdw_state;
		omit = s->omit_payload;
		ExplainPropertyUInteger("TreeDB rows fetched", NULL, s->visited, es);
		if (s->composite && s->batches)
			ExplainPropertyText("TreeDB secondary id bounds", "applied", es);
		if (s->batches)
		{
			ExplainPropertyUInteger("TreeDB native batch calls", NULL, s->batches, es);
			ExplainPropertyUInteger("TreeDB native rows packed", NULL, s->prefetched, es);
			if (s->omit_payload)
				ExplainPropertyText("TreeDB payload", "not requested", es);
			ExplainPropertyUInteger("TreeDB native arena bytes requested", NULL, s->arena_bytes,
									es);
		}
	}
	if (intVal(lthird(p->fdw_private)))
		ExplainPropertyText("TreeDB scan direction", "backward", es);
	ExplainPropertyText("TreeDB access",
						a == 2 ? (omit ? "secondary (bucket,id) B+tree index-only"
									   : "secondary (bucket,id) B+tree range + primary fetch")
						: a == 1 && list_member_int(rules, BTEqualStrategyNumber)
							? "primary key lookup"
						: a == 1 && rules ? "primary B+tree range"
										  : "full primary B+tree scan",
						es);
}
void t_register_scans(FdwRoutine *routine)
{
	routine->GetForeignRelSize = size_rel;
	routine->GetForeignPaths = paths;
	routine->GetForeignPlan = plan;
	routine->BeginForeignScan = begin;
	routine->IterateForeignScan = next;
	routine->ReScanForeignScan = reset_scan;
	routine->EndForeignScan = end_scan;
	routine->ExplainForeignScan = explain;
}
