#include "postgres.h"
#include <dlfcn.h>
#include <inttypes.h>
#include "access/reloptions.h"
#include "access/xact.h"
#include "catalog/pg_foreign_table_d.h"
#include "catalog/pg_class_d.h"
#include "executor/executor.h"
#include "catalog/pg_type_d.h"
#include "commands/defrem.h"
#include "common/hashfn.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "storage/lock.h"
#include "storage/ipc.h"
#include "utils/guc.h"
#include "utils/snapmgr.h"
#include "utils/memutils.h"
#include "utils/builtins.h"
#include "utils/rel.h"
#include "pgfdw.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(treedb_fdw_handler);
PG_FUNCTION_INFO_V1(treedb_fdw_validator);
PG_FUNCTION_INFO_V1(treedb_fdw_ffi_probe);

static __typeof__(&fdw_open) t_open;
static __typeof__(&fdw_begin_write) t_begin_write;
static __typeof__(&fdw_end) t_end;
__typeof__(&fdw_scan_open) t_scan_open;
__typeof__(&fdw_scan_close) t_scan_close;
__typeof__(&fdw_next_batch) t_next_batch;
__typeof__(&fdw_point) t_point;
__typeof__(&fdw_mutate) t_mutate;
__typeof__(&fdw_mutate_batch) t_mutate_batch;
__typeof__(&fdw_noop) t_noop;
static __typeof__(&fdw_timing) t_timing;
static bool loaded, writing, trace_timing;
static char pinned[49];
static LOCKTAG pin_tag;
static char owned[49];
static int staged_readers;
static int active_cursors;
static CommandId latest_stage = InvalidCommandId;

void t_note_stage(void)
{
	/* A successful mutation uses the command id even without a PG XID.
	 * Let this command advance before the next statement's snapshot. */
	latest_stage = GetCurrentCommandId(true);
}

void t_note_cursor_open(void)
{
	active_cursors++;
}

void t_note_cursor_close(void)
{
	if (active_cursors > 0)
		active_cursors--;
}

void t_check_read_cut(Snapshot snapshot)
{
	/* A STABLE function can retain the caller's snapshot even if the
	 * caller has no foreign RTE and started before this extension loaded.
	 * TreeDB cannot expose only the earlier stages of its native txn. */
	if (latest_stage != InvalidCommandId &&
		(!snapshot || !IsMVCCSnapshot(snapshot) || snapshot->curcid <= latest_stage))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("TreeDB read snapshot predates staged writes in this command")));
}

bool t_has_writer(void)
{
	return writing;
}

void t_drop_staged_read(void *hold)
{
	bool *live = hold;
	if (live && *live)
	{
		*live = false;
		staged_readers--;
	}
}

void *t_hold_staged_read(MemoryContext ctx)
{
	bool *live = MemoryContextAlloc(ctx, sizeof(*live));
	MemoryContextCallback *cb = MemoryContextAlloc(ctx, sizeof(*cb));
	*live = true;
	cb->func = t_drop_staged_read;
	cb->arg = live;
	MemoryContextRegisterResetCallback(ctx, cb);
	staged_readers++;
	return live;
}

typedef struct TreeExecFrame
{
	QueryDesc *query;
	struct TreeExecFrame *parent;
} TreeExecFrame;
static TreeExecFrame *running;
static ExecutorRun_hook_type prior_executor_run;

static void run_executor(QueryDesc *query, ScanDirection direction, uint64 count, bool execute_once)
{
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
	{
		running = frame.parent;
	}
	PG_END_TRY();
}

/*
 * Init of a nested modifying executor can occur while the surrounding SELECT
 * is running a volatile SQL function. A scan in the outer SELECT may not
 * have fetched its first row, so checking only the currently open native
 * cursors would miss it. Bound the guard to actively running executors, not
 * idle portals or subsequent statements in the same transaction.
 */
void t_check_nested_writer(EState *estate)
{
	TreeExecFrame *frame;
	for (frame = running; frame; frame = frame->parent)
	{
		ListCell *lc;
		if (frame->query->estate == estate)
			continue;
		foreach (lc, frame->query->plannedstmt->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
			if (rte->rtekind == RTE_RELATION && rte->relkind == RELKIND_FOREIGN_TABLE)
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								errmsg("nested TreeDB write inside a foreign-table query is unsupported")));
		}
	}
}

static void load_bridge(void)
{
	char libdir[MAXPGPATH], file[MAXPGPATH];
	void *lib;
	if (loaded)
		return;
	if (!IsUnderPostmaster || process_shared_preload_libraries_in_progress)
		elog(ERROR, "treedb_fdw requires an ordinary PostgreSQL backend");
	get_pkglib_path(my_exec_path, libdir);
	if (snprintf(file, sizeof(file), "%s/libtreedb_fdw_go.so", libdir) >= (int)sizeof(file))
		elog(ERROR, "TreeDB library path too long");
	lib = dlopen(file, RTLD_NOW | RTLD_LOCAL);
	if (!lib)
		elog(ERROR, "could not load TreeDB: %s", dlerror());
#define LOAD(name)                                                                                 \
	do                                                                                             \
	{                                                                                              \
		t_##name = dlsym(lib, "fdw_" #name);                                                       \
		if (!t_##name)                                                                             \
			elog(ERROR, "TreeDB bridge missing " #name);                                           \
	} while (0)
	LOAD(open);
	LOAD(begin_write);
	LOAD(point);
	LOAD(end);
	LOAD(timing);
	LOAD(scan_open);
	LOAD(scan_close);
	LOAD(next_batch);
	LOAD(mutate);
	LOAD(mutate_batch);
	LOAD(noop);
#undef LOAD
	loaded = true; /* Go shared libraries must remain loaded. */
}

void t_check(char *error, int sqlstate)
{
	if (error)
	{
		char *msg = pstrdup(error);
		free(error);
		ereport(ERROR, (errcode(sqlstate), errmsg("TreeDB: %s", msg)));
	}
}

/* Keep a dedicated session's store descriptor, never its transaction state. */
static void unpin(void)
{
	if (pinned[0])
	{
		if (LockHeldByMe(&pin_tag, ExclusiveLock, false))
			(void)LockRelease(&pin_tag, ExclusiveLock, true);
		pinned[0] = 0;
	}
}
static void close_session(int code, Datum arg)
{
	if (loaded)
	{
		char *e = t_end(0, 0, 0);
		if (e)
			free(e);
	}
}
static char *end_transaction(bool commit)
{
	int trace = trace_timing ? 1 : 0;
	char *e = t_end(commit, pinned[0] != 0, trace);
	active_cursors = 0;
	if (trace)
	{
		int64_t open_ns, begin_ns, body_ns, end_ns, close_ns;
		t_timing(&open_ns, &begin_ns, &body_ns, &end_ns, &close_ns);
		elog(LOG,
			 "treedb_fdw timing_ns open=%" PRId64 " begin=%" PRId64 " body=%" PRId64 " end=%" PRId64
			 " close=%" PRId64,
			 open_ns, begin_ns, body_ns - begin_ns, end_ns, close_ns);
	}
	if (e)
		unpin();
	return e;
}

static void finish(XactEvent event, void *unused)
{
	char *error;
	if (!owned[0])
	{
		/* Standalone fast-path session reads skip t_open/t_end when clean.
		 * If a range/secondary scan aborted before EndForeignScan, close
		 * any leaked Go iterators while retaining the pinned store. */
		if (active_cursors > 0 &&
			(event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT ||
			 event == XACT_EVENT_PRE_COMMIT))
		{
			error = t_end(0, pinned[0] != 0, 0);
			active_cursors = 0;
			if (error)
			{
				unpin();
				if (event == XACT_EVENT_PRE_COMMIT)
					t_check(error, ERRCODE_FDW_ERROR);
				else
				{
					elog(WARNING, "TreeDB abort cleanup: %s", error);
					free(error);
				}
			}
		}
		return;
	}
	if (event == XACT_EVENT_PRE_PREPARE)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("TreeDB does not support prepared transactions")));
	if (event == XACT_EVENT_PRE_COMMIT)
	{
		/* Ordinary local writes (heap, index, catalog) assign a PG XID.
		 * Reject even explicit XID allocation rather than reporting false atomicity. */
		if (writing && TransactionIdIsValid(GetTopTransactionIdIfAny()))
			ereport(
				ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot commit TreeDB writes in a transaction with a PostgreSQL XID"),
				 errhint(
					 "Commit TreeDB and ordinary PostgreSQL writes in separate transactions.")));
		error = end_transaction(writing);
		owned[0] = 0;
		writing = false;
		latest_stage = InvalidCommandId;
		t_check(error, ERRCODE_FDW_ERROR);
	}
	else if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT)
	{
		error = end_transaction(false);
		owned[0] = 0;
		writing = false;
		latest_stage = InvalidCommandId;
		if (error)
		{
			elog(WARNING, "TreeDB abort cleanup: %s", error);
			free(error);
		}
	}
}

void _PG_init(void)
{
	RegisterXactCallback(finish, NULL);
	/* Install before execution of a plan that has referenced our handler. */
	prior_executor_run = ExecutorRun_hook;
	ExecutorRun_hook = run_executor;
	before_shmem_exit(close_session, (Datum)0);
	DefineCustomBoolVariable(
		"treedb_fdw.log_timing",
		"Report native open/begin/transaction body/end/close times in the server log.", NULL,
		&trace_timing, false, PGC_SUSET, 0, NULL, NULL, NULL);
}

static bool valid_store(const char *s)
{
	return strlen(s) > 0 && strlen(s) < sizeof(owned) &&
		   strspn(s, "abcdefghijklmnopqrstuvwxyz0123456789_") == strlen(s);
}

Datum treedb_fdw_validator(PG_FUNCTION_ARGS)
{
	Oid catalog = PG_GETARG_OID(1);
	List *options = untransformRelOptions(PG_GETARG_DATUM(0));
	bool found = false, ownership = false;
	ListCell *lc;
	if (catalog == ForeignTableRelationId && !superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
						errmsg("only a superuser can map a TreeDB store")));
	foreach (lc, options)
	{
		DefElem *d = lfirst(lc);
		if (catalog == ForeignTableRelationId && !strcmp(d->defname, "ownership") && !ownership)
		{
			const char *mode = defGetString(d);
			if (strcmp(mode, "session") && strcmp(mode, "transaction"))
				elog(ERROR, "ownership must be transaction or session");
			ownership = true;
			continue;
		}
		if (catalog != ForeignTableRelationId || strcmp(d->defname, "store") != 0 || found)
			ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
							errmsg("invalid TreeDB option: %s", d->defname)));
		if (!valid_store(defGetString(d)))
			elog(ERROR, "store must be 1 to 48 lowercase ASCII letters, digits or underscores");
		found = true;
	}
	if (catalog == ForeignTableRelationId && !found)
		elog(ERROR, "TreeDB foreign table requires OPTION store");
	PG_RETURN_VOID();
}

/* Explicit no-op FFI boundary probe: measures PostgreSQL executor + cgo
 * crossing + full bytea allocation/copy floor without opening any TreeDB store.
 * t_noop deterministically overwrites all payload_bytes so no uninitialized
 * heap bytes are ever returned. */
Datum treedb_fdw_ffi_probe(PG_FUNCTION_ARGS)
{
	int64 id = PG_GETARG_INT64(0);
	int32 payload_bytes = PG_GETARG_INT32(1);
	bytea *result;
	if (payload_bytes < 0 || payload_bytes > (1 << 20))
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("payload_bytes must be between 0 and 1048576")));
	load_bridge();
	result = (bytea *)palloc(VARHDRSZ + payload_bytes);
	t_noop(id, VARDATA(result), (size_t)payload_bytes);
	SET_VARSIZE(result, VARHDRSZ + payload_bytes);
	PG_RETURN_BYTEA_P(result);
}

void t_store(Relation rel, bool write, bool allow_fast_read)
{
	ForeignTable *ft = GetForeignTable(RelationGetRelid(rel));
	TupleDesc desc = RelationGetDescr(rel);
	const char *store = NULL;
	bool session = false;
	ListCell *lc;
	LOCKTAG tag, gate;
	char path[MAXPGPATH];
	int locked = 0;
	static const Oid types[3] = {INT8OID, INT8OID, BYTEAOID};
	int j;
	if (desc->natts != 3)
		elog(ERROR, "TreeDB layout requires (id bigint, bucket bigint, payload bytea)");
	for (j = 0; j < 3; j++)
		if (TupleDescAttr(desc, j)->attisdropped || TupleDescAttr(desc, j)->atttypid != types[j])
			elog(ERROR, "TreeDB layout requires (id bigint, bucket bigint, payload bytea)");
	if (GetCurrentTransactionNestLevel() != 1)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("TreeDB access within a savepoint/subtransaction is unsupported")));
	if (IsolationUsesXactSnapshot())
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("TreeDB FDW currently requires READ COMMITTED")));
	if (write && XactReadOnly)
		ereport(ERROR,
				(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION), errmsg("read-only transaction")));
	if (write && staged_readers != 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("close the TreeDB cursor over staged writes before modifying the store")));
	foreach (lc, ft->options)
	{
		DefElem *d = lfirst(lc);
		if (!strcmp(d->defname, "store"))
			store = defGetString(d);
		if (!strcmp(d->defname, "ownership"))
			session = !strcmp(defGetString(d), "session");
	}
	if (!store || !valid_store(store))
		elog(ERROR, "invalid TreeDB store");
	if (pinned[0] && (strcmp(pinned, store) || !session))
		ereport(
			ERROR,
			(errcode(ERRCODE_OBJECT_IN_USE),
			 errmsg("this backend is dedicated to TreeDB store %s; disconnect to release ownership",
					pinned)));
	if (owned[0] && (strcmp(owned, store) || session != (pinned[0] != 0)))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("only one TreeDB store per transaction is supported")));
	if (!owned[0] && !write && allow_fast_read && pinned[0] && session && !writing &&
		!trace_timing && !IsTransactionBlock() && staged_readers == 0 &&
		latest_stage == InvalidCommandId)
	{
		/* Dedicated session already owns the open native store in Go, and this
		 * is a standalone read-only SELECT with timing disabled. Skip redundant
		 * t_open / t_end cgo round-trips; active_cursors guards abort cleanup. */
		return;
	}
	if (!owned[0])
	{
		int trace = trace_timing ? 1 : 0;
		load_bridge();
		if (snprintf(path, sizeof(path), "%s/treedb_fdw_%u_%s", DataDir, MyDatabaseId, store) >=
			(int)sizeof(path))
			elog(ERROR, "TreeDB path too long");
		/* Extension-specific key namespace; hash collisions only serialize unrelated stores. */
		SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, 0x54524442U,
							 hash_any((const unsigned char *)store, strlen(store)), 65534);
		/* Disjoint lock keys isolate ordinary transaction queuing from the optional
		 * dedicated-session lease. A competing lease fails promptly even if idle. */
		SET_LOCKTAG_ADVISORY(gate, MyDatabaseId, 0x54524442U,
							 hash_any((const unsigned char *)store, strlen(store)), 65533);
		if (!pinned[0])
		{
			char *error;
			if (LockAcquire(&gate, session ? ExclusiveLock : ShareLock, session, true) ==
				LOCKACQUIRE_NOT_AVAIL)
				ereport(ERROR,
						(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
						 errmsg("TreeDB store is busy with an incompatible ownership lease")));
			if (!session)
				(void)LockAcquire(&tag, ExclusiveLock, false, false);
			error = t_open(path, write, trace, &locked);
			if (error && session)
				(void)LockRelease(&gate, ExclusiveLock, true);
			/* DISCARD ALL / pg_advisory_unlock_all may release another
			 * backend's session-level SQL lock. The native OS lock remains
			 * authoritative: map contention to the same retryable SQLSTATE. */
			t_check(error, locked ? ERRCODE_LOCK_NOT_AVAILABLE
								  : ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION);
			if (session)
			{
				pin_tag = gate;
				strlcpy(pinned, store, sizeof(pinned));
			}
		}
		else
		{
			/* The C owner check above already picked the same backend-local
			 * store. Keep its path in Go rather than copying C string at each SQL BEGIN. */
			char *error = t_open(NULL, write, trace, &locked);
			if (error)
				unpin();
			t_check(error, ERRCODE_FDW_ERROR);
		}
		strlcpy(owned, store, sizeof(owned));
	}
	else if (write && !writing)
		t_check(t_begin_write(trace_timing ? 1 : 0), ERRCODE_FDW_ERROR);
	writing |= write;
}

Datum treedb_fdw_handler(PG_FUNCTION_ARGS)
{
	FdwRoutine *routine = makeNode(FdwRoutine);
	t_register_scans(routine);
	t_register_writes(routine);
	PG_RETURN_POINTER(routine);
}
