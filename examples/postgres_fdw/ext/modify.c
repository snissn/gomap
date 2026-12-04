#include "postgres.h"
#include "commands/explain.h"
#include "access/xact.h"
#include "catalog/pg_class_d.h"
#include "catalog/pg_type_d.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "optimizer/appendinfo.h"
#include "parser/parsetree.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "pgfdw.h"

/* SQL functions and triggers can start nested executors which never appear in
 * the outer planned RTEs. An active native writer has no command-start view
 * for another executor. Track the statement, not the whole SQL transaction. */
typedef struct TreeModifyState {
  TreeEngineKind engine;
  AttrNumber id_attr;
  bool batch_writes;
} TreeModifyState;

static inline bool is_coll_modify(const ResultRelInfo *r) {
  return r->ri_FdwState != NULL &&
         *((const TreeEngineKind *)r->ri_FdwState) != TREE_ENGINE_KV;
}

static EState *writer;

void t_check_estate(EState *state) {
  if (writer != NULL && writer != state)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("nested TreeDB access inside a modifying statement "
                           "is unsupported")));
}

static void leave_writer_cb(void *arg) {
  if (writer == arg) {
    ipc_discard_write_batch();
    writer = NULL;
  }
}

void t_leave_writer(EState *state) { leave_writer_cb(state); }

void t_enter_writer(EState *state) {
  MemoryContextCallback *cb;
  t_check_estate(state);
  if (writer != NULL)
    return;
  cb = MemoryContextAlloc(state->es_query_cxt, sizeof(*cb));
  cb->func = leave_writer_cb;
  cb->arg = state;
  MemoryContextRegisterResetCallback(state->es_query_cxt, cb);
  writer = state;
}

static void targets(PlannerInfo *root, Index rt, RangeTblEntry *rte,
                    Relation rel) {
  if (t_rel_engine_oid(RelationGetRelid(rel)) != TREE_ENGINE_KV) {
    col_add_update_targets(root, rt, rte, rel);
    return;
  }
  Var *id = makeVar(rt, 1, INT8OID, -1, InvalidOid, 0);
  (void)rte;
  add_row_identity_var(root, id, rt, "treedb_row_id");
}

static List *plan(PlannerInfo *root, ModifyTable *p, Index result, int i) {
  RangeTblEntry *rte = planner_rt_fetch(result, root);
  if (rte->rtekind == RTE_RELATION &&
      t_rel_engine_oid(rte->relid) != TREE_ENGINE_KV)
    return col_plan_modify(root, p, result, i);
  (void)i;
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
  if (t_rel_engine_oid(RelationGetRelid(r->ri_RelationDesc)) != TREE_ENGINE_KV) {
    col_begin_modify(mt, r, priv, i, flags);
    return;
  }
  ListCell *lc;
  int foreign_refs = 0;
  (void)priv;
  (void)i;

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
  TreeModifyState *ms = palloc0(sizeof(*ms));
  ms->engine = TREE_ENGINE_KV;
  r->ri_FdwState = ms;
  if (flags & EXEC_FLAG_EXPLAIN_ONLY)
    return;
  t_check_nested_writer(mt->ps.state);
  t_store(r->ri_RelationDesc, true, false);
  t_enter_writer(mt->ps.state);
  if (mt->operation == CMD_UPDATE || mt->operation == CMD_DELETE) {
    ms->id_attr = ExecFindJunkAttributeInTlist(
        outerPlanState(mt)->plan->targetlist, "treedb_row_id");
    if (!AttributeNumberIsValid(ms->id_attr))
      elog(ERROR, "TreeDB row identity is missing");
    /* BeginForeignModify runs before ExecInitModifyTable populates
     * ri_projectReturning, so check ModifyTable->returningLists directly. */
    ms->batch_writes =
        (((ModifyTable *)mt->ps.plan)->returningLists == NIL) &&
        (r->ri_projectReturning == NULL) &&
        (r->ri_RelationDesc->trigdesc == NULL ||
         r->ri_RelationDesc->trigdesc->numtriggers == 0);
    ipc_begin_write_batch(ms->batch_writes);
  }
}

static int64_t oldid(ResultRelInfo *r, TupleTableSlot *p) {
  TreeModifyState *ms = (TreeModifyState *)r->ri_FdwState;
  bool null;
  Datum d = ExecGetJunkAttribute(p, ms->id_attr, &null);
  if (null)
    elog(ERROR, "NULL TreeDB row identity");
  return DatumGetInt64(d);
}

static void modify(int op, int64_t id, int64_t bucket, bytea *b) {
  int dup = 0;
  char *e = ipc_mutate(op, id, bucket, b ? VARDATA_ANY(b) : NULL,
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

static void begin_insert(ModifyTableState *mt, ResultRelInfo *r) {
  if (t_rel_engine_oid(RelationGetRelid(r->ri_RelationDesc)) != TREE_ENGINE_KV) {
    col_begin_direct_insert(mt, r);
    return;
  }
  if (r->ri_RootResultRelInfo)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("TreeDB foreign partition routing is unsupported")));
  TreeModifyState *ms = palloc0(sizeof(*ms));
  ms->engine = TREE_ENGINE_KV;
  r->ri_FdwState = ms;
  t_check_nested_writer(mt->ps.state);
  t_store(r->ri_RelationDesc, true, false);
  t_enter_writer(mt->ps.state);
}

static TupleTableSlot *ins(EState *e, ResultRelInfo *r, TupleTableSlot *s,
                           TupleTableSlot *p) {
  if (is_coll_modify(r))
    return col_exec_insert(e, r, s, p);
  (void)e;
  return write_row(1, r, s, p);
}

static TupleTableSlot *upd(EState *e, ResultRelInfo *r, TupleTableSlot *s,
                           TupleTableSlot *p) {
  if (is_coll_modify(r))
    return col_exec_update(e, r, s, p);
  (void)e;
  return write_row(2, r, s, p);
}

static TupleTableSlot *del(EState *e, ResultRelInfo *r, TupleTableSlot *s,
                           TupleTableSlot *p) {
  if (is_coll_modify(r))
    return col_exec_delete(e, r, s, p);
  int64_t id = oldid(r, p);
  if (r->ri_projectReturning) {
    MemoryContext old = MemoryContextSwitchTo(GetPerTupleMemoryContext(e));
    bool found = t_point_row(id, s);
    MemoryContextSwitchTo(old);
    if (!found)
      elog(ERROR, "TreeDB delete target disappeared");
  }
  modify(3, id, 0, NULL);
  return s;
}

static void end(EState *e, ResultRelInfo *r) {
  if (is_coll_modify(r)) {
    col_end_modify(e, r);
    return;
  }
  TreeModifyState *ms = (TreeModifyState *)r->ri_FdwState;
  if (ms && ms->batch_writes) {
    ms->batch_writes = false;
    t_check(ipc_flush_write_batch(), ERRCODE_FDW_ERROR);
  }
  t_leave_writer(e);
}

static void end_insert(EState *e, ResultRelInfo *r) {
  if (is_coll_modify(r)) {
    col_end_direct_insert(e, r);
    return;
  }
  end(e, r);
}

static int batch_size(ResultRelInfo *r) {
  bool is_coll = r->ri_FdwState != NULL
                     ? is_coll_modify(r)
                     : (t_rel_engine_oid(RelationGetRelid(r->ri_RelationDesc)) !=
                        TREE_ENGINE_KV);
  if (is_coll)
    return col_batch_size(r);
  return 128;
}

static TupleTableSlot **batch_insert(EState *e, ResultRelInfo *r,
                                     TupleTableSlot **s, TupleTableSlot **p,
                                     int *n) {
  if (is_coll_modify(r))
    return col_exec_batch_insert(e, r, s, p, n);
  (void)e;
  (void)r;
  (void)p;
  ipc_batch_insert(s, *n);
  return s;
}

static void explain_modify(ModifyTableState *mt, ResultRelInfo *r, List *priv,
                           int subplan_index, ExplainState *es) {
  if (t_rel_engine_oid(RelationGetRelid(r->ri_RelationDesc)) != TREE_ENGINE_KV) {
    col_explain_modify(mt, r, priv, subplan_index, es);
    return;
  }
  (void)priv;
  (void)subplan_index;
  ExplainPropertyText("TreeDB engine", "kv", es);
  if (mt->operation == CMD_UPDATE || mt->operation == CMD_DELETE) {
    bool batched =
        (((ModifyTable *)mt->ps.plan)->returningLists == NIL) &&
        (r->ri_projectReturning == NULL) &&
        (r->ri_RelationDesc->trigdesc == NULL ||
         r->ri_RelationDesc->trigdesc->numtriggers == 0);
    ExplainPropertyText("TreeDB write mode",
                        batched ? "batched" : "unbuffered", es);
  }
}

void t_register_writes(FdwRoutine *r) {
  r->AddForeignUpdateTargets = targets;
  r->ExplainForeignModify = explain_modify;
  r->PlanForeignModify = plan;
  r->BeginForeignModify = begin;
  r->BeginForeignInsert = begin_insert;
  r->ExecForeignInsert = ins;
  r->GetForeignModifyBatchSize = batch_size;
  r->ExecForeignBatchInsert = batch_insert;
  r->ExecForeignUpdate = upd;
  r->ExecForeignDelete = del;
  r->EndForeignModify = end;
  r->EndForeignInsert = end_insert;
}
