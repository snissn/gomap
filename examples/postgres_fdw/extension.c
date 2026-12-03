#include "postgres.h"
#include <dlfcn.h>
#include "access/reloptions.h"
#include "access/xact.h"
#include "catalog/pg_foreign_table_d.h"
#include "catalog/pg_type_d.h"
#include "commands/defrem.h"
#include "common/hashfn.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "storage/lock.h"
#include "utils/builtins.h"
#include "utils/rel.h"
#include "pgfdw.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(treedb_fdw_handler);
PG_FUNCTION_INFO_V1(treedb_fdw_validator);

static __typeof__(&fdw_open) t_open;
static __typeof__(&fdw_end) t_end;
__typeof__(&fdw_scan_open) t_scan_open;
__typeof__(&fdw_scan_close) t_scan_close;
__typeof__(&fdw_next) t_next;
__typeof__(&fdw_mutate) t_mutate;
static bool loaded, writing;
static char owned[49];

static void
load_bridge(void)
{
	char libdir[MAXPGPATH], file[MAXPGPATH];
	void *lib;
	if (loaded) return;
	if (!IsUnderPostmaster || process_shared_preload_libraries_in_progress)
		elog(ERROR, "treedb_fdw requires an ordinary PostgreSQL backend");
	get_pkglib_path(my_exec_path, libdir);
	if (snprintf(file,sizeof(file),"%s/libtreedb_fdw_go.so",libdir) >= (int)sizeof(file))
		elog(ERROR, "TreeDB library path too long");
	lib=dlopen(file,RTLD_NOW|RTLD_LOCAL);
	if (!lib) elog(ERROR, "could not load TreeDB: %s",dlerror());
#define LOAD(name) do { t_##name=dlsym(lib,"fdw_" #name); if (!t_##name) elog(ERROR,"TreeDB bridge missing " #name); } while (0)
	LOAD(open); LOAD(end); LOAD(scan_open); LOAD(scan_close); LOAD(next); LOAD(mutate);
#undef LOAD
	loaded=true; /* Go shared libraries must remain loaded. */
}

void
t_check(char *error, int code)
{
	if (error) {
		char *msg=pstrdup(error);
		free(error);
		ereport(ERROR,(errcode(code),errmsg("TreeDB: %s",msg)));
	}
}

static void
finish(XactEvent event, void *unused)
{
	char *error;
	if (!owned[0]) return;
	if (event==XACT_EVENT_PRE_PREPARE)
		ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("TreeDB does not support prepared transactions")));
	if (event==XACT_EVENT_PRE_COMMIT) {
		/* Ordinary local writes (heap, index, catalog) assign a PG XID.
		 * Reject even explicit XID allocation rather than reporting false atomicity. */
		if (writing && TransactionIdIsValid(GetTopTransactionIdIfAny()))
			ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("cannot commit TreeDB writes in a transaction with a PostgreSQL XID"),
				errhint("Commit TreeDB and ordinary PostgreSQL writes in separate transactions.")));
		error=t_end(writing ? 1 : 0);
		owned[0]=0; writing=false;
		t_check(error,ERRCODE_FDW_ERROR);
	} else if (event==XACT_EVENT_ABORT || event==XACT_EVENT_PARALLEL_ABORT) {
		error=t_end(0); owned[0]=0; writing=false;
		if (error) {elog(WARNING,"TreeDB abort cleanup: %s",error);free(error);}
	}
}

void
_PG_init(void)
{
	RegisterXactCallback(finish,NULL);
}

static bool
valid_store(const char *s)
{
	return strlen(s)>0 && strlen(s)<sizeof(owned) &&
		strspn(s,"abcdefghijklmnopqrstuvwxyz0123456789_")==strlen(s);
}

Datum
treedb_fdw_validator(PG_FUNCTION_ARGS)
{
	Oid catalog=PG_GETARG_OID(1);
	List *options=untransformRelOptions(PG_GETARG_DATUM(0));
	bool found=false;
	if (catalog==ForeignTableRelationId && !superuser()) ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("only a superuser can map a TreeDB store")));
	ListCell *lc;
	foreach(lc,options) {
		DefElem *d=lfirst(lc);
		if (catalog!=ForeignTableRelationId || strcmp(d->defname,"store")!=0 || found)
			ereport(ERROR,(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),errmsg("invalid TreeDB option: %s",d->defname)));
		if (!valid_store(defGetString(d))) elog(ERROR,"store must be 1 to 48 lowercase ASCII letters, digits or underscores");
		found=true;
	}
	if (catalog==ForeignTableRelationId && !found) elog(ERROR,"TreeDB foreign table requires OPTION store");
	PG_RETURN_VOID();
}

void
t_store(Relation rel,bool write)
{
	ForeignTable *ft=GetForeignTable(RelationGetRelid(rel));
	TupleDesc desc=RelationGetDescr(rel);
	const char *store=NULL;
	ListCell *lc;
	LOCKTAG tag;
	char path[MAXPGPATH];
	static const Oid types[3]={INT8OID,INT8OID,BYTEAOID};
	int j;
	if (desc->natts!=3) elog(ERROR,"TreeDB layout requires (id bigint, bucket bigint, payload bytea)");
	for (j=0;j<3;j++)
		if (TupleDescAttr(desc,j)->attisdropped || TupleDescAttr(desc,j)->atttypid!=types[j])
			elog(ERROR,"TreeDB layout requires (id bigint, bucket bigint, payload bytea)");
	if (GetCurrentTransactionNestLevel()!=1)
		ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("TreeDB access within a savepoint/subtransaction is unsupported")));
	if (IsolationUsesXactSnapshot())
		ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("TreeDB FDW currently requires READ COMMITTED")));
	if (write && XactReadOnly)
		ereport(ERROR,(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),errmsg("read-only transaction")));
	foreach(lc,ft->options) {
		DefElem *d=lfirst(lc);
		if (!strcmp(d->defname,"store")) store=defGetString(d);
	}
	if (!store || !valid_store(store)) elog(ERROR,"invalid TreeDB store");
	if (owned[0] && strcmp(owned,store))
		ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("only one TreeDB store per transaction is supported")));
	if (!owned[0]) {
		load_bridge();
		if (snprintf(path,sizeof(path),"%s/treedb_fdw_%u_%s",DataDir,MyDatabaseId,store)>=(int)sizeof(path))
			elog(ERROR,"TreeDB path too long");
		/* Extension-specific key namespace; hash collisions only serialize unrelated stores. */
		SET_LOCKTAG_ADVISORY(tag,MyDatabaseId,0x54524442U,hash_any((const unsigned char *)store,strlen(store)),65534);
		(void)LockAcquire(&tag,ExclusiveLock,false,false);
		t_check(t_open(path),ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION);
		strlcpy(owned,store,sizeof(owned));
	}
	writing|=write;
}

Datum
treedb_fdw_handler(PG_FUNCTION_ARGS)
{
	FdwRoutine *r=makeNode(FdwRoutine);
	t_register_scans(r);t_register_writes(r);
	PG_RETURN_POINTER(r);
}
