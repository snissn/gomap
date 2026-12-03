#ifndef PG_TREEDB_FDW_H
#define PG_TREEDB_FDW_H
#include "postgres.h"
#if PG_VERSION_NUM < 170000 || PG_VERSION_NUM >= 180000
#error "treedb_fdw currently supports PostgreSQL 17.x"
#endif
#include "foreign/fdwapi.h"
#include "libtreedb_fdw_go.h"
extern __typeof__(&fdw_scan_open) t_scan_open;
extern __typeof__(&fdw_scan_close) t_scan_close;
extern __typeof__(&fdw_next_batch) t_next_batch;
extern __typeof__(&fdw_point) t_point;
extern __typeof__(&fdw_mutate) t_mutate;
extern __typeof__(&fdw_mutate_batch) t_mutate_batch;
extern __typeof__(&fdw_noop) t_noop;
void t_check(char *error, int sqlstate);
void t_store(Relation rel, bool write, bool allow_fast_read);
void t_check_estate(EState *estate);
void t_check_nested_writer(EState *estate);
void t_note_stage(void);
void t_note_cursor_open(void);
void t_note_cursor_close(void);
void t_check_read_cut(Snapshot snapshot);
bool t_has_writer(void);
void *t_hold_staged_read(MemoryContext ctx);
void t_drop_staged_read(void *hold);
bool t_point_row(int64_t id, TupleTableSlot *slot);
void t_register_scans(FdwRoutine *routine);
void t_register_writes(FdwRoutine *routine);
#endif
