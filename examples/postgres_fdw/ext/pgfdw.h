#ifndef PG_TREEDB_FDW_H
#define PG_TREEDB_FDW_H
#include "postgres.h"
#if PG_VERSION_NUM < 170000 || PG_VERSION_NUM >= 180000
#error "treedb_ipc currently supports PostgreSQL 17.x"
#endif
#include "foreign/fdwapi.h"

/* Wire scan flags matching src/main.go */
#define IPC_SCAN_REVERSE 0x01
#define IPC_SCAN_OMIT_PAYLOAD 0x02
#define IPC_SCAN_IMPLICIT_BEGIN 0x04

/* Client transport & protocol (client.c) */
char *ipc_open(const char *store, bool write, bool oneshot, bool defer_begin);
char *ipc_end(bool commit);
void ipc_close_session(void);
char *ipc_point(int64_t id, bool omit_payload, int *present, int64_t *bucket,
                void *dst, size_t cap, size_t *n);
char *ipc_scan_open(int kind, int64_t lo, int64_t hi, uint8_t flags,
                    uint64_t *out_cursor);
char *ipc_composite_open(int64_t bucket, int64_t lo, int64_t hi, uint8_t flags,
                         uint64_t *out_cursor);
char *ipc_next(uint64_t cursor, int *present, int64_t *id, int64_t *bucket,
               void *dst, size_t cap, size_t *n);
void ipc_scan_close(uint64_t cursor);
char *ipc_mutate(int op, int64_t id, int64_t bucket, const void *payload,
                 int len, int *dup);
void ipc_begin_write_batch(bool allow_batch);
char *ipc_flush_write_batch(void);
void ipc_discard_write_batch(void);
void ipc_batch_insert(TupleTableSlot **slots, int count);

/* Extension lifecycle (extension.c) */
void t_check(char *error, int code);
void t_store(Relation rel, bool write, bool oneshot);
bool t_has_active_txn(void);
void t_check_estate(EState *state);
void t_check_nested_writer(EState *estate);
bool t_has_writer(void);
bool ipc_nested_plan(void);
void *t_hold_staged_read(MemoryContext ctx);
void t_drop_staged_read(void *hold);
bool t_point_row(int64_t id, TupleTableSlot *slot);
void t_register_scans(FdwRoutine *r);
void t_register_writes(FdwRoutine *r);
#endif
