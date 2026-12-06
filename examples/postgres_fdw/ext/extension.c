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
#include "utils/guc.h"
#include <ctype.h>
#include <stdlib.h>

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

void t_check_coll_err(char *error) {
  if (!error)
    return;
  int code = ERRCODE_FDW_ERROR;
  if (strncmp(error, "ERR_RYW:", 8) == 0 ||
      strncmp(error, "ERR_UNSUPPORTED:", 16) == 0)
    code = ERRCODE_FEATURE_NOT_SUPPORTED;
  else if (strncmp(error, "ERR_DUP:", 8) == 0)
    code = ERRCODE_UNIQUE_VIOLATION;
  else if (strncmp(error, "ERR_NOT_NULL:", 13) == 0)
    code = ERRCODE_NOT_NULL_VIOLATION;
  else if (strncmp(error, "ERR_CONFLICT:", 13) == 0)
    code = ERRCODE_T_R_SERIALIZATION_FAILURE;
  else if (strncmp(error, "ERR_STAGING_LIMIT:", 18) == 0 ||
           strncmp(error, "ERR_QUERY_LIMIT:", 16) == 0)
    code = ERRCODE_PROGRAM_LIMIT_EXCEEDED;
  t_check(error, code);
}

static bool parse_engine_str(const char *s, TreeEngineKind *out) {
  if (!s)
    return false;
  if (pg_strcasecmp(s, "kv") == 0) {
    *out = TREE_ENGINE_KV;
    return true;
  }
  if (pg_strcasecmp(s, "row") == 0) {
    *out = TREE_ENGINE_ROW;
    return true;
  }
  if (pg_strcasecmp(s, "document") == 0) {
    *out = TREE_ENGINE_DOCUMENT;
    return true;
  }
  if (pg_strcasecmp(s, "column") == 0) {
    *out = TREE_ENGINE_COLUMN;
    return true;
  }
  if (pg_strcasecmp(s, "hybrid") == 0) {
    *out = TREE_ENGINE_HYBRID;
    return true;
  }
  if (pg_strcasecmp(s, "vector") == 0) {
    *out = TREE_ENGINE_VECTOR;
    return true;
  }
  return false;
}

const char *t_engine_name(TreeEngineKind eng) {
  switch (eng) {
  case TREE_ENGINE_KV:
    return "kv";
  case TREE_ENGINE_ROW:
    return "row";
  case TREE_ENGINE_DOCUMENT:
    return "document";
  case TREE_ENGINE_COLUMN:
    return "column";
  case TREE_ENGINE_HYBRID:
    return "hybrid";
  case TREE_ENGINE_VECTOR:
    return "vector";
  default:
    return "unknown";
  }
}

TreeEngineKind t_rel_engine_oid(Oid relid) {
  ForeignTable *ft = GetForeignTable(relid);
  ListCell *lc;
  foreach (lc, ft->options) {
    DefElem *d = lfirst(lc);
    if (strcmp(d->defname, "engine") == 0) {
      TreeEngineKind eng = TREE_ENGINE_KV;
      if (!parse_engine_str(defGetString(d), &eng))
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("invalid TreeDB engine: %s", defGetString(d))));
      return eng;
    }
  }
  return TREE_ENGINE_KV;
}

static void close_session(int code, Datum arg) {
  (void)code;
  (void)arg;
  ipc_close_session();
}

static void finish(XactEvent event, void *unused) {
  char *error;
  (void)unused;

  if (event == XACT_EVENT_PRE_PREPARE && (owned[0] || col_xact_is_active()))
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("TreeDB does not support prepared transactions")));

  if (owned[0]) {
    if (event == XACT_EVENT_PRE_COMMIT) {
      if (writing && TransactionIdIsValid(GetTopTransactionIdIfAny()))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("cannot commit TreeDB writes in a transaction "
                               "with a PostgreSQL XID"),
                        errhint("Commit TreeDB and ordinary PostgreSQL writes "
                                "in separate transactions.")));
      error = ipc_end(writing);
      owned[0] = 0;
      writing = false;
      opened_oneshot = false;
      t_check(error, ERRCODE_FDW_ERROR);
    } else if (event == XACT_EVENT_ABORT ||
               event == XACT_EVENT_PARALLEL_ABORT) {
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

  col_xact_callback(event);
}

char *treedb_ipc_vector_query_mode = NULL;
char *treedb_ipc_vector_quant_index = NULL;
int treedb_ipc_vector_rerank_candidates = 0;

void _PG_init(void) {
  DefineCustomIntVariable(
      "treedb_ipc.rpc_timeout_ms",
      "Socket wait timeout in milliseconds for TreeDB IPC RPCs.",
      NULL,
      &treedb_ipc_rpc_timeout_ms,
      60000,
      1000,
      600000,
      PGC_USERSET,
      GUC_UNIT_MS,
      NULL, NULL, NULL);
  DefineCustomStringVariable(
      "treedb_ipc.vector_query_mode",
      "Vector ANN query mode (auto, exact, quantized_rerank, quantized_only).",
      NULL,
      &treedb_ipc_vector_query_mode,
      "auto",
      PGC_USERSET,
      0,
      NULL, NULL, NULL);
  DefineCustomStringVariable(
      "treedb_ipc.vector_quant_index",
      "Optional quantized vector index name override (scalar_u8, rabitq_1bit).",
      NULL,
      &treedb_ipc_vector_quant_index,
      "",
      PGC_USERSET,
      0,
      NULL, NULL, NULL);
  DefineCustomIntVariable(
      "treedb_ipc.vector_rerank_candidates",
      "Number of quantized candidates to rerank with exact FP32 (0 = auto).",
      NULL,
      &treedb_ipc_vector_rerank_candidates,
      0,
      0,
      65536,
      PGC_USERSET,
      0,
      NULL, NULL, NULL);
  RegisterXactCallback(finish, NULL);
  prior_executor_run = ExecutorRun_hook;
  ExecutorRun_hook = run_executor;
  before_shmem_exit(close_session, (Datum)0);
}

static bool valid_store(const char *s) {
  return strlen(s) > 0 && strlen(s) < sizeof(owned) &&
         strspn(s, "abcdefghijklmnopqrstuvwxyz0123456789_") == strlen(s);
}

static bool valid_ident(const char *s) {
  size_t len = strlen(s);
  if (len == 0 || len > 63)
    return false;
  if (!(isalpha((unsigned char)s[0]) || s[0] == '_'))
    return false;
  for (size_t i = 1; i < len; i++) {
    if (!(isalnum((unsigned char)s[i]) || s[i] == '_'))
      return false;
  }
  return true;
}

static bool valid_metric(const char *s) {
  return pg_strcasecmp(s, "cosine") == 0 || pg_strcasecmp(s, "l2") == 0 ||
         pg_strcasecmp(s, "euclidean") == 0 || pg_strcasecmp(s, "ip") == 0 ||
         pg_strcasecmp(s, "dot") == 0 || pg_strcasecmp(s, "inner_product") == 0;
}

static bool valid_doc_format(const char *s) {
  return pg_strcasecmp(s, "json") == 0 ||
         pg_strcasecmp(s, "template-v1") == 0 ||
         pg_strcasecmp(s, "template_v1") == 0;
}

Datum treedb_ipc_validator(PG_FUNCTION_ARGS) {
  Oid catalog = PG_GETARG_OID(1);
  List *options = untransformRelOptions(PG_GETARG_DATUM(0));
  bool has_store = false, has_engine = false, has_pk = false,
       has_indexes = false, has_columns = false, has_sort_key = false,
       has_vector_col = false, has_vector_dim = false, has_metric = false,
       has_vector_quant = false, has_vector_rerank = false,
       has_vector_m = false, has_vector_ef_c = false,
       has_vector_rep = false, has_doc_format = false;
  const char *doc_format_val = NULL;
  TreeEngineKind engine = TREE_ENGINE_KV;
  ListCell *lc;

  if (catalog == ForeignTableRelationId && !superuser())
    ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    errmsg("only a superuser can map a TreeDB store")));

  foreach (lc, options) {
    DefElem *d = lfirst(lc);
    const char *name = d->defname;
    const char *val = defGetString(d);

    if (catalog != ForeignTableRelationId)
      ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                      errmsg("invalid TreeDB IPC option: %s", name)));

    if (strcmp(name, "store") == 0) {
      if (has_store)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      if (!valid_store(val))
        elog(ERROR, "store must be 1 to 48 lowercase ASCII letters, digits or "
                    "underscores");
      has_store = true;
    } else if (strcmp(name, "engine") == 0) {
      if (has_engine)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      if (!parse_engine_str(val, &engine))
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("invalid TreeDB engine \"%s\" (expected one of: kv, row, "
                        "document, column, hybrid, vector)",
                        val)));
      has_engine = true;
    } else if (strcmp(name, "pk") == 0) {
      if (has_pk)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      if (!valid_ident(val))
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("invalid pk column identifier: %s", val)));
      has_pk = true;
    } else if (strcmp(name, "indexes") == 0) {
      if (has_indexes)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      if (strlen(val) >= 512)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        errmsg("indexes option exceeds maximum length 511")));
      has_indexes = true;
    } else if (strcmp(name, "columns") == 0) {
      if (has_columns)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      if (strlen(val) == 0)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("columns option cannot be empty")));
      if (strlen(val) >= 1024)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        errmsg("columns option exceeds maximum length 1023")));
      has_columns = true;
    } else if (strcmp(name, "sort_key") == 0) {
      if (has_sort_key)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      if (strlen(val) == 0)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("sort_key option cannot be empty")));
      if (strlen(val) >= 256)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        errmsg("sort_key option exceeds maximum length 255")));
      has_sort_key = true;
    } else if (strcmp(name, "vector_col") == 0) {
      if (has_vector_col)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      if (!valid_ident(val))
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("invalid vector_col identifier: %s", val)));
      has_vector_col = true;
    } else if (strcmp(name, "vector_dim") == 0) {
      char *endp = NULL;
      long dim;
      if (has_vector_dim)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      dim = strtol(val, &endp, 10);
      if (!endp || *endp != '\0' || dim <= 0 || dim > 65536)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("vector_dim must be an integer between 1 and 65536")));
      has_vector_dim = true;
    } else if (strcmp(name, "metric") == 0) {
      if (has_metric)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      if (!valid_metric(val))
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("invalid vector metric \"%s\" (expected cosine, l2, or ip)",
                        val)));
      has_metric = true;
    } else if (strcmp(name, "vector_quant") == 0) {
      if (has_vector_quant)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      if (strlen(val) >= 64)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        errmsg("vector_quant option exceeds maximum length 63")));
      has_vector_quant = true;
    } else if (strcmp(name, "vector_rerank_candidates") == 0) {
      char *endp = NULL;
      long rc;
      if (has_vector_rerank)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      rc = strtol(val, &endp, 10);
      if (!endp || *endp != '\0' || rc < 0 || rc > 65536)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("vector_rerank_candidates must be an integer between 0 and 65536")));
      has_vector_rerank = true;
    } else if (strcmp(name, "vector_m") == 0) {
      char *endp = NULL;
      long vm;
      if (has_vector_m)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      vm = strtol(val, &endp, 10);
      if (!endp || *endp != '\0' || vm < 4 || vm > 128)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("vector_m must be an integer between 4 and 128")));
      has_vector_m = true;
    } else if (strcmp(name, "vector_ef_construction") == 0) {
      char *endp = NULL;
      long vef;
      if (has_vector_ef_c)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      vef = strtol(val, &endp, 10);
      if (!endp || *endp != '\0' || vef < 8 || vef > 2048)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("vector_ef_construction must be an integer between 8 and 2048")));
      has_vector_ef_c = true;
    } else if (strcmp(name, "vector_representation") == 0) {
      if (has_vector_rep)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      if (strlen(val) >= 64)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        errmsg("vector_representation option exceeds maximum length 63")));
      if (val[0] != '\0' &&
          pg_strcasecmp(val, "legacy") != 0 &&
          pg_strcasecmp(val, "cosine_normalized_f32_v1") != 0)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("invalid vector_representation: %s (expected legacy or cosine_normalized_f32_v1)", val)));
      has_vector_rep = true;
    } else if (strcmp(name, "document_format") == 0) {
      if (has_doc_format)
        ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                        errmsg("duplicate TreeDB IPC option: %s", name)));
      doc_format_val = val;
      has_doc_format = true;
    } else {
      ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                      errmsg("invalid TreeDB IPC option: %s", name)));
    }
  }

  if (catalog == ForeignTableRelationId) {
    if (!has_store)
      elog(ERROR, "TreeDB foreign table requires OPTION store");

    if (engine == TREE_ENGINE_KV) {
      if (has_pk || has_indexes || has_columns || has_sort_key ||
          has_vector_col || has_vector_dim || has_metric || has_vector_quant || has_vector_rerank || has_vector_m || has_vector_ef_c || has_vector_rep || has_doc_format)
        ereport(ERROR,
                (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                 errmsg("collection engine options (pk, indexes, columns, "
                        "sort_key, vector_col, vector_dim, metric, "
                        "document_format) are not valid for engine 'kv'")));
    } else {
      if ((engine == TREE_ENGINE_COLUMN || engine == TREE_ENGINE_HYBRID) &&
          !has_columns)
        ereport(ERROR,
                (errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
                 errmsg("TreeDB engine '%s' requires OPTION columns",
                        t_engine_name(engine))));
      if ((engine == TREE_ENGINE_ROW || engine == TREE_ENGINE_DOCUMENT) &&
          (has_columns || has_sort_key))
        ereport(ERROR,
                (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
                 errmsg("options columns/sort_key are only valid for column, "
                        "hybrid, or vector engines")));
      if (has_sort_key && !has_columns)
        ereport(ERROR, (errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
                        errmsg("option sort_key requires option columns")));
      if (engine == TREE_ENGINE_VECTOR && (!has_vector_col || !has_vector_dim))
        ereport(ERROR,
                (errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
                 errmsg("TreeDB engine 'vector' requires OPTION "
                        "vector_col and OPTION vector_dim")));
      if (has_vector_col != has_vector_dim)
        ereport(ERROR,
                (errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
                 errmsg("options vector_col and vector_dim must be specified "
                        "together")));
      if (has_metric && !has_vector_col)
        ereport(ERROR, (errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
                        errmsg("option metric requires vector_col")));
      if ((has_vector_quant || has_vector_rerank || has_vector_m || has_vector_ef_c || has_vector_rep) && !has_vector_col)
        ereport(ERROR, (errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
                        errmsg("options vector_quant/vector_rerank_candidates/vector_m/vector_ef_construction/vector_representation require vector_col")));
      if (has_doc_format) {
        if (pg_strcasecmp(doc_format_val, "bson") == 0) {
          if (engine == TREE_ENGINE_ROW)
            ereport(ERROR,
                    (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                     errmsg("document_format 'bson' is not supported by "
                            "postgres_fdw; use 'template_v1' for engine "
                            "'row'")));
          ereport(ERROR,
                  (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                   errmsg("document_format 'bson' is not supported by "
                          "postgres_fdw; use 'template_v1' or 'json'")));
        }
        if (!valid_doc_format(doc_format_val)) {
          if (engine == TREE_ENGINE_ROW)
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("invalid document_format \"%s\" (expected "
                            "template_v1 for engine 'row')",
                            doc_format_val)));
          ereport(ERROR,
                  (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                   errmsg("invalid document_format \"%s\" (expected json or "
                          "template_v1)",
                          doc_format_val)));
        }
        if (engine == TREE_ENGINE_ROW &&
            pg_strcasecmp(doc_format_val, "json") == 0)
          ereport(ERROR,
                  (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                   errmsg("document_format 'json' is not supported for "
                          "engine 'row'; use 'template_v1'")));
      }
    }
  }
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
  if (write && col_xact_has_writes())
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("cannot modify multiple TreeDB stores in one transaction")));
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
  (void)fcinfo;
  t_register_scans(r);
  t_register_writes(r);
  PG_RETURN_POINTER(r);
}
