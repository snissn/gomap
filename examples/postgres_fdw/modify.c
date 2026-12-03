#include "postgres.h"
#include "access/xact.h"
#include "commands/trigger.h"
#include "catalog/pg_type_d.h"
#include "catalog/pg_class_d.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "optimizer/appendinfo.h"
#include "utils/rel.h"
#include "utils/memutils.h"
#include "pgfdw.h"

/* SQL functions and triggers can start nested executors which never appear in
 * the outer planned RTEs. An active native writer has no command-start view
 * for another executor. Track the statement, not the whole SQL transaction. */
static EState *writer;
static char skip_insert_batch;

void t_check_estate(EState *state)
{
	if (writer != NULL && writer != state)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("nested TreeDB access inside a modifying statement is unsupported")));
}

static void leave_writer(void *arg)
{
	if (writer == arg)
		writer = NULL;
}

static void enter_writer(EState *state)
{
	MemoryContextCallback *cb;
	t_check_estate(state);
	if (writer != NULL)
		return;
	/* Normally EndForeignModify/Insert clears the marker. A query-context
	 * callback covers error paths where PostgreSQL skips executor shutdown. */
	cb = MemoryContextAlloc(state->es_query_cxt, sizeof(*cb));
	cb->func = leave_writer;
	cb->arg = state;
	MemoryContextRegisterResetCallback(state->es_query_cxt, cb);
	writer = state;
}

static void targets(PlannerInfo *root, Index rt, RangeTblEntry *rte, Relation rel)
{
	Var *id = makeVar(rt, 1, INT8OID, -1, InvalidOid, 0);
	add_row_identity_var(root, id, rt, "treedb_row_id");
}
static List *plan(PlannerInfo *root, ModifyTable *p, Index result, int i)
{
	/* PostgreSQL heap ModifyTable suppresses duplicate target TIDs in an
	 * UPDATE FROM or DELETE USING. A foreign row is not a PostgreSQL TID.
	 * Until we have a matching target-identity filter, refuse this SQL shape. */
	if ((p->operation == CMD_UPDATE || p->operation == CMD_DELETE) &&
		list_length(root->parse->jointree->fromlist) > 1)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("TreeDB UPDATE FROM and DELETE USING are unsupported")));
	if (p->onConflictAction != ONCONFLICT_NONE)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("ON CONFLICT is unsupported on TreeDB foreign tables")));
	return NIL;
}
static void begin(ModifyTableState *mt, ResultRelInfo *r, List *priv, int i, int flags)
{
	ListCell *lc;
	int foreign_refs = 0;

	/* Native tx reads include earlier staged writes. A second scan of the
	 * target in a correlated subplan could consequently see this statement's
	 * writes, rather than PostgreSQL's command-start snapshot. Scan the
	 * planner's flattened RTEs; this also catches aliases and CTE subqueries.
	 * Permit a plain generated-row source (e.g. INSERT ... generate_series). */
	foreach (lc, mt->ps.state->es_plannedstmt->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		if (rte->rtekind == RTE_RELATION && rte->relkind == RELKIND_FOREIGN_TABLE)
			foreign_refs++;
	}
	if (foreign_refs > 1)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("additional foreign-table references in a TreeDB modifying "
							   "statement are unsupported")));
	if (flags & EXEC_FLAG_EXPLAIN_ONLY)
		return;
	t_check_nested_writer(mt->ps.state);
	t_store(r->ri_RelationDesc, true, false);
	enter_writer(mt->ps.state);
	/* Avoid PostgreSQL's extra row and plan slot materialization for a
	 * single-row INSERT. */
	if (mt->operation == CMD_INSERT && outerPlanState(mt)->plan->plan_rows <= 1)
		r->ri_FdwState = &skip_insert_batch;
	if (mt->operation == CMD_UPDATE || mt->operation == CMD_DELETE)
	{
		AttrNumber *junk = palloc(sizeof(*junk));
		*junk = ExecFindJunkAttributeInTlist(outerPlanState(mt)->plan->targetlist, "treedb_row_id");
		if (!AttributeNumberIsValid(*junk))
			elog(ERROR, "TreeDB row identity is missing");
		r->ri_FdwState = junk;
	}
}
static int64_t oldid(ResultRelInfo *r, TupleTableSlot *p)
{
	bool null;
	Datum d = ExecGetJunkAttribute(p, *(AttrNumber *)r->ri_FdwState, &null);
	if (null)
		elog(ERROR, "NULL TreeDB row identity");
	return DatumGetInt64(d);
}
static void modify(int op, int64_t id, int64_t bucket, bytea *b)
{
	int dup = 0;
	char *e =
		t_mutate(op, id, bucket, b ? VARDATA_ANY(b) : NULL, b ? VARSIZE_ANY_EXHDR(b) : 0, &dup);
	t_check(e, dup ? ERRCODE_UNIQUE_VIOLATION : ERRCODE_FDW_ERROR);
	t_note_stage();
}
static void required_row(TupleTableSlot *s)
{
	slot_getallattrs(s);
	if (s->tts_isnull[0] || s->tts_isnull[1] || s->tts_isnull[2])
		ereport(ERROR,
				(errcode(ERRCODE_NOT_NULL_VIOLATION), errmsg("TreeDB columns cannot be NULL")));
}
static TupleTableSlot *write_row(int op, ResultRelInfo *r, TupleTableSlot *s, TupleTableSlot *p)
{
	int64_t id, bucket;
	bytea *b;
	required_row(s);
	id = DatumGetInt64(s->tts_values[0]);
	bucket = DatumGetInt64(s->tts_values[1]);
	if (op == 2 && id != oldid(r, p))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("TreeDB primary key updates are unsupported")));
	b = DatumGetByteaPP(s->tts_values[2]);
	modify(op, id, bucket, b);
	if (b != (bytea *)DatumGetPointer(s->tts_values[2]))
		pfree(b);
	return s;
}
/* PostgreSQL routes COPY and partition inserts through BeginForeignInsert,
 * not BeginForeignModify. Bind the correct store and mark it writable before
 * the first row; otherwise an unrelated open transaction can be mistaken for
 * this destination. Partition routing has additional snapshot semantics. */
static void begin_insert(ModifyTableState *mt, ResultRelInfo *r)
{
	if (r->ri_RootResultRelInfo)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("TreeDB foreign partition routing is unsupported")));
	t_check_nested_writer(mt->ps.state);
	t_store(r->ri_RelationDesc, true, false);
	enter_writer(mt->ps.state);
	/* PostgreSQL COPY materializes up to 1,000 tuples before it calls this
	 * FDW's batch callback. Our byte cap cannot limit that upstream copy.
	 * Keep COPY streaming through one reusable slot. */
	r->ri_FdwState = &skip_insert_batch;
}
static TupleTableSlot *ins(EState *e, ResultRelInfo *r, TupleTableSlot *s, TupleTableSlot *p)
{
	return write_row(1, r, s, p);
}
static int insert_batch_size(ResultRelInfo *r)
{
	TriggerDesc *trig = r->ri_TrigDesc;

	/* Preserve PostgreSQL's row-at-a-time behavior when expression evaluation
	 * or trigger callbacks observe the modification. Partition routing is
	 * rejected in begin_insert regardless of batching. */
	if (r->ri_FdwState == &skip_insert_batch || r->ri_RootResultRelInfo ||
		r->ri_projectReturning || r->ri_WithCheckOptions ||
		(trig && (trig->trig_insert_before_row || trig->trig_insert_after_row ||
				  trig->trig_insert_instead_row)))
		return 1;
	return TD_FDW_INSERT_BATCH_ROWS;
}

static TupleTableSlot **ins_batch(EState *e, ResultRelInfo *r, TupleTableSlot **slots,
								  TupleTableSlot **planSlots, int *count)
{
	struct td_fdw_insert_row rows[TD_FDW_INSERT_BATCH_ROWS];
	bytea *detached[TD_FDW_INSERT_BATCH_ROWS];
	int applied = 0;

	if (*count < 1 || *count > TD_FDW_INSERT_BATCH_ROWS)
		elog(ERROR, "invalid TreeDB FDW insert batch size");

	while (applied < *count)
	{
		Size bytes = 0;
		int n = 0;
		int dup = 0;
		char *error;

		CHECK_FOR_INTERRUPTS();
		do
		{
			TupleTableSlot *s = slots[applied + n];
			Datum raw;
			bytea *payload;

			required_row(s);
			raw = s->tts_values[2];
			payload = DatumGetByteaPP(raw);
			detached[n] = (payload != (bytea *)DatumGetPointer(raw)) ? payload : NULL;
			rows[n].id = DatumGetInt64(s->tts_values[0]);
			rows[n].bucket = DatumGetInt64(s->tts_values[1]);
			rows[n].payload = VARDATA_ANY(payload);
			rows[n].len = VARSIZE_ANY_EXHDR(payload);
			bytes += rows[n].len;
			n++;
			/* Allow one larger row without spending an unbounded time
			 * inside Go. The row and byte caps are not commit boundaries. */
		} while (applied + n < *count && bytes < 256 * 1024);

		error = t_mutate_batch(rows, n, &dup);
		for (int i = 0; i < n; i++)
			if (detached[i])
				pfree(detached[i]);
		t_check(error, dup ? ERRCODE_UNIQUE_VIOLATION : ERRCODE_FDW_ERROR);
		t_note_stage();
		CHECK_FOR_INTERRUPTS();
		applied += n;
	}
	return slots; /* all original rows were staged, or the statement errored */
}

static TupleTableSlot *upd(EState *e, ResultRelInfo *r, TupleTableSlot *s, TupleTableSlot *p)
{
	return write_row(2, r, s, p);
}
static TupleTableSlot *del(EState *e, ResultRelInfo *r, TupleTableSlot *s, TupleTableSlot *p)
{
	int64_t id = oldid(r, p);
	if (r->ri_projectReturning)
	{
		/* PostgreSQL switches to per-row memory for scans but not for
		 * this write callback's returning datum. Keep it until the
		 * projection is consumed, not until the whole DELETE ends. */
		MemoryContext old = MemoryContextSwitchTo(GetPerTupleMemoryContext(e));
		bool found = t_point_row(id, s);
		MemoryContextSwitchTo(old);
		if (!found)
			elog(ERROR, "TreeDB delete target disappeared");
	}
	modify(3, id, 0, NULL);
	return s;
}
static void end(EState *e, ResultRelInfo *r) { leave_writer(e); }
void t_register_writes(FdwRoutine *routine)
{
	routine->AddForeignUpdateTargets = targets;
	routine->PlanForeignModify = plan;
	routine->BeginForeignModify = begin;
	routine->BeginForeignInsert = begin_insert;
	routine->ExecForeignInsert = ins;
	routine->ExecForeignBatchInsert = ins_batch;
	routine->GetForeignModifyBatchSize = insert_batch_size;
	routine->ExecForeignUpdate = upd;
	routine->ExecForeignDelete = del;
	routine->EndForeignModify = end;
	routine->EndForeignInsert = end;
}
