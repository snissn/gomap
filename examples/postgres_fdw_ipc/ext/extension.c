#include "postgres.h"
#include "access/reloptions.h"
#include "access/xact.h"
#include "catalog/pg_class_d.h"
#include "catalog/pg_foreign_table_d.h"
#include "catalog/pg_type_d.h"
#include "commands/defrem.h"
#include "executor/executor.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "storage/ipc.h"
#include "utils/builtins.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "pgfdw.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(treedb_ipc_handler);
PG_FUNCTION_INFO_V1(treedb_ipc_validator);

static bool writing;
static bool opened_oneshot;
static char owned[49];
static int staged_readers;

bool t_has_writer(void) { return writing; }
bool t_has_active_txn(void) { return owned[0] != 0; }

void t_drop_staged_read(void *hold) {
  bool *live = hold;
  if (live && *live) {
    *live = false;
    staged_readers--;
  }
}

void *t_hold_staged_read(MemoryContext ctx) {
  bool *live = MemoryContextAlloc(ctx, sizeof(*live));
  MemoryContextCallback *cb = MemoryContextAlloc(ctx, sizeof(*cb));
  *live = true;
  cb->func = t_drop_staged_read;
  cb->arg = live;
  MemoryContextRegisterResetCallback(ctx, cb);
  staged_readers++;
  return live;
}

typedef struct TreeExecFrame {
  QueryDesc *query;
  struct TreeExecFrame *parent;
} TreeExecFrame;
static TreeExecFrame *running;
static ExecutorRun_hook_type prior_executor_run;

bool ipc_nested_plan(void) { return running != NULL; }

static void run_executor(QueryDesc *query, ScanDirection direction,
                         uint64 count, bool execute_once) {
  TreeExecFrame frame = {query, running};
  running = &frame;
  PG_TRY();
  {
    if (prior_executor_run)
      prior_executor_run(query, direction, count, execute_once);
    else
      standard_ExecutorRun(query, direction, count, execute_once);
  }
  PG_FINALLY();
  { running = frame.parent; }
  PG_END_TRY();
}

/*
 * Init of a nested modifying executor can occur while the surrounding SELECT
 * is running a volatile SQL function. A scan in the outer SELECT may not
 * have fetched its first row, so checking only the currently open native
 * cursors would miss it. Bound the guard to actively running executors, not
 * idle portals or subsequent statements in the same transaction.
 */
void t_check_nested_writer(EState *estate) {
  TreeExecFrame *frame;
  for (frame = running; frame; frame = frame->parent) {
    ListCell *lc;
    if (frame->query->estate == estate)
      continue;
    foreach (lc, frame->query->plannedstmt->rtable) {
      RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
      if (rte->rtekind == RTE_RELATION && rte->relkind == RELKIND_FOREIGN_TABLE)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("nested TreeDB write inside a foreign-table "
                               "query is unsupported")));
    }
  }
}

void t_check(char *error, int code) {
  if (error) {
    char *msg = pstrdup(error);
    free(error);
    ereport(ERROR, (errcode(code), errmsg("TreeDB: %s", msg)));
  }
}

static void close_session(int code, Datum arg) { ipc_close_session(); }

static void finish(XactEvent event, void *unused) {
  char *error;
  if (!owned[0])
    return;
  if (event == XACT_EVENT_PRE_PREPARE)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("TreeDB does not support prepared transactions")));
  if (event == XACT_EVENT_PRE_COMMIT) {
    /* Ordinary local writes (heap, index, catalog) assign a PG XID.
     * Reject even explicit XID allocation rather than reporting false
     * atomicity. */
    if (writing && TransactionIdIsValid(GetTopTransactionIdIfAny()))
      ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                      errmsg("cannot commit TreeDB writes in a transaction "
                             "with a PostgreSQL XID"),
                      errhint("Commit TreeDB and ordinary PostgreSQL writes in "
                              "separate transactions.")));
    error = ipc_end(writing);
    owned[0] = 0;
    writing = false;
    opened_oneshot = false;
    t_check(error, ERRCODE_FDW_ERROR);
  } else if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT) {
    error = ipc_end(false);
    owned[0] = 0;
    writing = false;
    opened_oneshot = false;
    if (error) {
      elog(WARNING, "TreeDB abort cleanup: %s", error);
      free(error);
    }
  }
}

void _PG_init(void) {
  RegisterXactCallback(finish, NULL);
  prior_executor_run = ExecutorRun_hook;
  ExecutorRun_hook = run_executor;
  before_shmem_exit(close_session, (Datum)0);
}

static bool valid_store(const char *s) {
  return strlen(s) > 0 && strlen(s) < sizeof(owned) &&
         strspn(s, "abcdefghijklmnopqrstuvwxyz0123456789_") == strlen(s);
}

Datum treedb_ipc_validator(PG_FUNCTION_ARGS) {
  Oid catalog = PG_GETARG_OID(1);
  List *options = untransformRelOptions(PG_GETARG_DATUM(0));
  bool found = false;
  ListCell *lc;
  if (catalog == ForeignTableRelationId && !superuser())
    ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    errmsg("only a superuser can map a TreeDB store")));
  foreach (lc, options) {
    DefElem *d = lfirst(lc);
    if (catalog != ForeignTableRelationId || strcmp(d->defname, "store") != 0 ||
        found)
      ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                      errmsg("invalid TreeDB IPC option: %s", d->defname)));
    if (!valid_store(defGetString(d)))
      elog(ERROR, "store must be 1 to 48 lowercase ASCII letters, digits or "
                  "underscores");
    found = true;
  }
  if (catalog == ForeignTableRelationId && !found)
    elog(ERROR, "TreeDB foreign table requires OPTION store");
  PG_RETURN_VOID();
}

void t_store(Relation rel, bool write, bool oneshot) {
  ForeignTable *ft = GetForeignTable(RelationGetRelid(rel));
  TupleDesc desc = RelationGetDescr(rel);
  const char *store = NULL;
  ListCell *lc;
  static const Oid types[3] = {INT8OID, INT8OID, BYTEAOID};
  int j;

  if (desc->natts != 3)
    elog(ERROR,
         "TreeDB layout requires (id bigint, bucket bigint, payload bytea)");
  for (j = 0; j < 3; j++)
    if (TupleDescAttr(desc, j)->attisdropped ||
        TupleDescAttr(desc, j)->atttypid != types[j])
      elog(ERROR,
           "TreeDB layout requires (id bigint, bucket bigint, payload bytea)");
  if (GetCurrentTransactionNestLevel() != 1)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("TreeDB access within a savepoint/subtransaction is "
                           "unsupported")));
  if (IsolationUsesXactSnapshot())
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("TreeDB FDW currently requires READ COMMITTED")));
  if (write && XactReadOnly)
    ereport(ERROR, (errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
                    errmsg("read-only transaction")));
  if (write && staged_readers != 0)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("close the TreeDB cursor over staged writes before "
                           "modifying the store")));
  foreach (lc, ft->options) {
    DefElem *d = lfirst(lc);
    if (!strcmp(d->defname, "store"))
      store = defGetString(d);
  }
  if (!store || !valid_store(store))
    elog(ERROR, "invalid TreeDB store");
  if (strcmp(store, "bench") && strcmp(store, "echo"))
    elog(ERROR, "IPC test server only maps bench and echo");
  if (owned[0] && strcmp(owned, store))
    elog(ERROR, "one TreeDB store per transaction");
  if (owned[0] && write && opened_oneshot)
    elog(ERROR, "one-shot read cannot be upgraded to a writer");
  if (!owned[0]) {
    bool use_oneshot = !write && oneshot;
    bool defer_begin =
        !use_oneshot && !IsTransactionBlock() && strcmp(store, "echo") != 0;
    t_check(ipc_open(store, write, use_oneshot, defer_begin),
            ERRCODE_FDW_ERROR);
    strlcpy(owned, store, sizeof(owned));
    opened_oneshot = use_oneshot;
  }
  writing |= write;
}

Datum treedb_ipc_handler(PG_FUNCTION_ARGS) {
  FdwRoutine *r = makeNode(FdwRoutine);
  t_register_scans(r);
  t_register_writes(r);
  PG_RETURN_POINTER(r);
}
