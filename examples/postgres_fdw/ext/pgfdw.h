#ifndef PG_TREEDB_FDW_H
#define PG_TREEDB_FDW_H
#include "postgres.h"
#if PG_VERSION_NUM < 170000 || PG_VERSION_NUM >= 180000
#error "treedb_ipc currently supports PostgreSQL 17.x"
#endif
#include "access/xact.h"
#include "commands/explain.h"
#include "foreign/fdwapi.h"
#include "nodes/pathnodes.h"
#include "nodes/plannodes.h"

/* Wire scan flags matching src/main.go */
#define IPC_SCAN_REVERSE 0x01
#define IPC_SCAN_OMIT_PAYLOAD 0x02
#define IPC_SCAN_IMPLICIT_BEGIN 0x04

/* Wire aggregate opcodes & column codes matching src/agg.go */
#define IPC_AGG_OP_GROUP_KEY 0
#define IPC_AGG_OP_COUNT 1
#define IPC_AGG_OP_SUM 2
#define IPC_AGG_OP_MIN 3
#define IPC_AGG_OP_MAX 4

#define IPC_AGG_COL_NONE 0
#define IPC_AGG_COL_ID 1
#define IPC_AGG_COL_BUCKET 2

#define IPC_AGG_MAX_SPECS 32

/* Collection engine types & wire constants matching src/collections_store.go */
typedef enum TreeEngineKind {
  TREE_ENGINE_KV = 0,
  TREE_ENGINE_ROW = 1,
  TREE_ENGINE_DOCUMENT = 2,
  TREE_ENGINE_COLUMN = 3,
  TREE_ENGINE_HYBRID = 4,
  TREE_ENGINE_VECTOR = 5
} TreeEngineKind;

#define COLL_OP_PREFIX 'E'
#define COLL_SUB_OPEN 1
#define COLL_SUB_GET 2
#define COLL_SUB_MUT_BATCH 3
#define COLL_SUB_QUERY_OPEN 4
#define COLL_SUB_QUERY_NEXT 5
#define COLL_SUB_QUERY_CLOSE 6
#define COLL_SUB_TXN_END 7
#define COLL_SUB_REBUILD_VECTOR 8
#define COLL_SUB_MULTI_GET 9

#define COL_TYPE_INT8 1
#define COL_TYPE_INT4 2
#define COL_TYPE_FLOAT8 3
#define COL_TYPE_BOOL 4
#define COL_TYPE_TEXT 5
#define COL_TYPE_BYTEA 6
#define COL_TYPE_JSONB 7
#define COL_TYPE_FLOAT4ARRAY 8
#define COL_TYPE_NUMERIC_TEXT 9

#define COLL_FLAG_WRITE 0x01
#define COLL_FLAG_EXPLICIT_TXN 0x02
#define COLL_FLAG_ONESHOT 0x04
#define COLL_FLAG_DELETE_RETURNING 0x08
#define COLL_FLAG_AUTOCOMMIT_RO 0x20
#define COLL_FLAG_NO_CREATE 0x10

#define COLL_QFLAG_EXPLICIT_TXN 0x01
#define COLL_QFLAG_ONESHOT 0x02
#define COLL_QFLAG_EXPLAIN_ONLY 0x04
#define COLL_QFLAG_IS_AGG 0x08
#define COLL_QFLAG_IS_VECTOR 0x10

#define COLL_AGG_GROUP_KEY 0
#define COLL_AGG_COUNT_STAR 1
#define COLL_AGG_COUNT 2
#define COLL_AGG_SUM 3
#define COLL_AGG_MIN 4
#define COLL_AGG_MAX 5
#define COLL_AGG_AVG 6

#define COLL_PRED_EQ 1
#define COLL_PRED_NEQ 2
#define COLL_PRED_LT 3
#define COLL_PRED_LTE 4
#define COLL_PRED_GT 5
#define COLL_PRED_GTE 6
#define COLL_PRED_IS_NULL 7
#define COLL_PRED_IS_NOT_NULL 8

#define COLL_LIT_NONE 0
#define COLL_LIT_INT64 1
#define COLL_LIT_FLOAT64 2
#define COLL_LIT_BOOL 3
#define COLL_LIT_TEXT 4

#define COLL_MUT_INSERT 1
#define COLL_MUT_UPDATE 2
#define COLL_MUT_DELETE 3

#define COLL_COL_STAR 0xFFFF
#define COLL_COL_SCORE 0xFFFE

/* Magic tag placed as linitial(fdw_private) for collection upper plans */
#define COLL_UPPER_PLAN_TAG 0x434F4C4C

/* Configurable GUC: socket wait timeout in ms (extension.c / client.c) */
extern int treedb_ipc_rpc_timeout_ms;
extern char *treedb_ipc_vector_query_mode;
extern char *treedb_ipc_vector_quant_index;
extern int treedb_ipc_vector_rerank_candidates;

/* Client transport & protocol (client.c) */
char *ipc_open(const char *store, bool write, bool oneshot, bool defer_begin);
char *ipc_end(bool commit);
void ipc_close_session(void);
char *ipc_raw_call(const void *req, size_t req_len,
                   const unsigned char **out_body, size_t *out_len);
uint64_t ipc_conn_generation(void);
bool ipc_is_connected(void);
void ipc_drop_if_peer_closed(void);
char *ipc_point(int64_t id, bool omit_payload, int *present, int64_t *bucket,
                void *dst, size_t cap, size_t *n);
char *ipc_scan_open(int kind, int64_t lo, int64_t hi, uint8_t flags,
                    uint64_t *out_cursor);
char *ipc_composite_open(int64_t bucket, int64_t lo, int64_t hi, uint8_t flags,
                         uint64_t *out_cursor);
char *ipc_next(uint64_t cursor, int *present, int64_t *id, int64_t *bucket,
               void *dst, size_t cap, size_t *n);
void ipc_scan_close(uint64_t cursor);
char *ipc_agg(int index_kind, int grouped, int64_t lo, int64_t hi,
              int num_specs, const uint8_t *spec_ops, const uint8_t *spec_cols,
              uint64_t *out_cursor, const unsigned char **out_body,
              size_t *out_len);
char *ipc_agg_next(uint64_t cursor, uint64_t *out_cursor,
                   const unsigned char **out_body, size_t *out_len);
void ipc_agg_close(uint64_t cursor);
char *ipc_mutate(int op, int64_t id, int64_t bucket, const void *payload,
                 int len, int *dup);
void ipc_begin_write_batch(bool allow_batch);
char *ipc_flush_write_batch(void);
void ipc_discard_write_batch(void);
void ipc_batch_insert(TupleTableSlot **slots, int count);

/* Extension lifecycle (extension.c) */
void t_check(char *error, int code);
void t_check_coll_err(char *error);
TreeEngineKind t_rel_engine_oid(Oid relid);
const char *t_engine_name(TreeEngineKind eng);
void t_store(Relation rel, bool write, bool oneshot);
bool t_has_active_txn(void);
void t_check_estate(EState *state);
void t_check_nested_writer(EState *estate);
bool t_has_writer(void);
void t_enter_writer(EState *state);
void t_leave_writer(EState *state);
bool ipc_nested_plan(void);
void *t_hold_staged_read(MemoryContext ctx);
void t_drop_staged_read(void *hold);
bool t_point_row(int64_t id, TupleTableSlot *slot);
void t_register_scans(FdwRoutine *r);
void t_register_writes(FdwRoutine *r);

/* Shared scan helpers (scan.c) */
int t_key_qual(RestrictInfo *ri, Index rel, int *strat, Expr **rhs);
bool t_range_bounds(ForeignScanState *node, List *exprs, List *strategies,
                    int offset, int64_t *lo, int64_t *hi);
bool t_plan_oneshot_eligible(const PlannedStmt *ps, const ForeignScan *p);

/* Upper-rel aggregate pushdown (agg.c) */
void t_add_foreign_upper_paths(PlannerInfo *root, UpperRelationKind stage,
                               RelOptInfo *input_rel, RelOptInfo *output_rel,
                               void *extra);
ForeignScan *t_agg_plan(PlannerInfo *root, RelOptInfo *output_rel,
                        ForeignPath *best_path, List *tlist, Plan *outer);
void t_agg_begin(ForeignScanState *node, int flags);
TupleTableSlot *t_agg_next(ForeignScanState *node);
void t_agg_rescan(ForeignScanState *node);
void t_agg_end(ForeignScanState *node);
void t_agg_explain(ForeignScanState *node, ExplainState *es);

/* Collection engine FDW hooks (collection.c) */
bool col_is_upper_plan(const List *fdw_private);
bool col_is_base_plan(const List *fdw_private);
void col_get_rel_size(PlannerInfo *root, RelOptInfo *baserel, Oid foreigntableid);
void col_get_paths(PlannerInfo *root, RelOptInfo *baserel, Oid foreigntableid);
void col_add_upper_paths(PlannerInfo *root, UpperRelationKind stage,
                         RelOptInfo *input_rel, RelOptInfo *output_rel,
                         void *extra, Oid foreigntableid);
ForeignScan *col_get_plan(PlannerInfo *root, RelOptInfo *baserel,
                          Oid foreigntableid, ForeignPath *best_path,
                          List *tlist, List *scan_clauses, Plan *outer_plan);
ForeignScan *col_get_upper_plan(PlannerInfo *root, RelOptInfo *output_rel,
                                ForeignPath *best_path, List *tlist,
                                Plan *outer_plan);
void col_begin_scan(ForeignScanState *node, int eflags);
TupleTableSlot *col_iterate_scan(ForeignScanState *node);
void col_rescan(ForeignScanState *node);
void col_end_scan(ForeignScanState *node);
void col_explain_scan(ForeignScanState *node, ExplainState *es);

void col_add_update_targets(PlannerInfo *root, Index rtindex,
                            RangeTblEntry *target_rte, Relation target_relation);
List *col_plan_modify(PlannerInfo *root, ModifyTable *plan,
                      Index resultRelation, int subplan_index);
void col_begin_modify(ModifyTableState *mtstate, ResultRelInfo *rinfo,
                      List *fdw_private, int subplan_index, int eflags);
TupleTableSlot *col_exec_insert(EState *estate, ResultRelInfo *rinfo,
                                TupleTableSlot *slot, TupleTableSlot *planSlot);
TupleTableSlot *col_exec_update(EState *estate, ResultRelInfo *rinfo,
                                TupleTableSlot *slot, TupleTableSlot *planSlot);
TupleTableSlot *col_exec_delete(EState *estate, ResultRelInfo *rinfo,
                                TupleTableSlot *slot, TupleTableSlot *planSlot);
void col_end_modify(EState *estate, ResultRelInfo *rinfo);
void col_begin_direct_insert(ModifyTableState *mtstate, ResultRelInfo *rinfo);
void col_end_direct_insert(EState *estate, ResultRelInfo *rinfo);
int col_batch_size(ResultRelInfo *rinfo);
TupleTableSlot **col_exec_batch_insert(EState *estate, ResultRelInfo *rinfo,
                                       TupleTableSlot **slots,
                                       TupleTableSlot **planSlots,
                                       int *numSlots);
void col_explain_modify(ModifyTableState *mtstate, ResultRelInfo *rinfo,
                        List *fdw_private, int subplan_index, ExplainState *es);
void col_xact_callback(XactEvent event);
bool col_xact_has_writes(void);
bool col_xact_is_active(void);
#endif
