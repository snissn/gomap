#include "postgres.h"
#include "access/xact.h"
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

void t_check_estate(EState *state) {
  if (writer != NULL && writer != state)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("nested TreeDB access inside a modifying statement "
                           "is unsupported")));
}

static void leave_writer(void *arg) {
  if (writer == arg)
    writer = NULL;
}

static void enter_writer(EState *state) {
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

static void targets(PlannerInfo *root, Index rt, RangeTblEntry *rte,
                    Relation rel) {
  Var *id = makeVar(rt, 1, INT8OID, -1, InvalidOid, 0);
  add_row_identity_var(root, id, rt, "treedb_row_id");
}
static List *plan(PlannerInfo *root, ModifyTable *p, Index result, int i) {
  /* PostgreSQL heap ModifyTable suppresses duplicate target TIDs in an
   * UPDATE FROM or DELETE USING. A foreign row is not a PostgreSQL TID.
   * Until we have a matching target-identity filter, refuse this SQL shape. */
  if ((p->operation == CMD_UPDATE || p->operation == CMD_DELETE) &&
      list_length(root->parse->jointree->fromlist) > 1)
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("TreeDB UPDATE FROM and DELETE USING are unsupported")));
  if (p->onConflictAction != ONCONFLICT_NONE)
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("ON CONFLICT is unsupported on TreeDB foreign tables")));
  return NIL;
}
static void begin(ModifyTableState *mt, ResultRelInfo *r, List *priv, int i,
                  int flags) {
  ListCell *lc;
  int foreign_refs = 0;

  /* Native tx reads include earlier staged writes. A second scan of the
   * target in a correlated subplan could consequently see this statement's
   * writes, rather than PostgreSQL's command-start snapshot. Scan the
   * planner's flattened RTEs; this also catches aliases and CTE subqueries.
   * Permit a plain generated-row source (e.g. INSERT ... generate_series). */
  foreach (lc, mt->ps.state->es_plannedstmt->rtable) {
    RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
    if (rte->rtekind == RTE_RELATION && rte->relkind == RELKIND_FOREIGN_TABLE)
      foreign_refs++;
  }
  if (foreign_refs > 1)
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("additional foreign-table references in a TreeDB modifying "
                    "statement are unsupported")));
  if (flags & EXEC_FLAG_EXPLAIN_ONLY)
    return;
  t_check_nested_writer(mt->ps.state);
  t_store(r->ri_RelationDesc, true);
  enter_writer(mt->ps.state);
  if (mt->operation == CMD_UPDATE || mt->operation == CMD_DELETE) {
    AttrNumber *junk = palloc(sizeof(*junk));
    *junk = ExecFindJunkAttributeInTlist(outerPlanState(mt)->plan->targetlist,
                                         "treedb_row_id");
    if (!AttributeNumberIsValid(*junk))
      elog(ERROR, "TreeDB row identity is missing");
    r->ri_FdwState = junk;
  }
}
static int64_t oldid(ResultRelInfo *r, TupleTableSlot *p) {
  bool null;
  Datum d = ExecGetJunkAttribute(p, *(AttrNumber *)r->ri_FdwState, &null);
  if (null)
    elog(ERROR, "NULL TreeDB row identity");
  return DatumGetInt64(d);
}
static void modify(int op, int64_t id, int64_t bucket, bytea *b) {
  int dup = 0;
  char *e = t_mutate(op, id, bucket, b ? VARDATA_ANY(b) : NULL,
                     b ? VARSIZE_ANY_EXHDR(b) : 0, &dup);
  t_check(e, dup ? ERRCODE_UNIQUE_VIOLATION : ERRCODE_FDW_ERROR);
}
static TupleTableSlot *write_row(int op, ResultRelInfo *r, TupleTableSlot *s,
                                 TupleTableSlot *p) {
  int64_t id, bucket;
  bytea *b;
  slot_getallattrs(s);
  if (s->tts_isnull[0] || s->tts_isnull[1] || s->tts_isnull[2])
    ereport(ERROR, (errcode(ERRCODE_NOT_NULL_VIOLATION),
                    errmsg("TreeDB columns cannot be NULL")));
  id = DatumGetInt64(s->tts_values[0]);
  bucket = DatumGetInt64(s->tts_values[1]);
  if (op == 2 && id != oldid(r, p))
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("TreeDB primary key updates are unsupported")));
  b = DatumGetByteaPP(s->tts_values[2]);
  modify(op, id, bucket, b);
  return s;
}
/* PostgreSQL routes COPY and partition inserts through BeginForeignInsert,
 * not BeginForeignModify. Bind the correct store and mark it writable before
 * the first row; otherwise an unrelated open transaction can be mistaken for
 * this destination. Partition routing has additional snapshot semantics. */
static void begin_insert(ModifyTableState *mt, ResultRelInfo *r) {
  if (r->ri_RootResultRelInfo)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("TreeDB foreign partition routing is unsupported")));
  t_check_nested_writer(mt->ps.state);
  t_store(r->ri_RelationDesc, true);
  enter_writer(mt->ps.state);
}
static TupleTableSlot *ins(EState *e, ResultRelInfo *r, TupleTableSlot *s,
                           TupleTableSlot *p) {
  return write_row(1, r, s, p);
}
static TupleTableSlot *upd(EState *e, ResultRelInfo *r, TupleTableSlot *s,
                           TupleTableSlot *p) {
  return write_row(2, r, s, p);
}
static TupleTableSlot *del(EState *e, ResultRelInfo *r, TupleTableSlot *s,
                           TupleTableSlot *p) {
  int64_t id = oldid(r, p);
  if (r->ri_projectReturning) {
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
extern void ipc_batch_insert(TupleTableSlot **slots, int n);
static int batch_size(ResultRelInfo *r) { return 128; }
static TupleTableSlot **batch_insert(EState *e, ResultRelInfo *r,
                                     TupleTableSlot **s, TupleTableSlot **p,
                                     int *n) {
  ipc_batch_insert(s, *n);
  return s;
}
void t_register_writes(FdwRoutine *r) {
  r->AddForeignUpdateTargets = targets;
  r->PlanForeignModify = plan;
  r->BeginForeignModify = begin;
  r->BeginForeignInsert = begin_insert;
  r->ExecForeignInsert = ins;
  r->GetForeignModifyBatchSize = batch_size;
  r->ExecForeignBatchInsert = batch_insert;
  r->ExecForeignUpdate = upd;
  r->ExecForeignDelete = del;
  r->EndForeignModify = end;
  r->EndForeignInsert = end;
}
