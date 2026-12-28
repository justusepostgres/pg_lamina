/* Background workers: the query server, and the reconciler with its helpers for each database.
 *
 * What they do is in src/pg/workers.blood; here is what they need of PostgreSQL. */
#include "bridge.h"

#include <sys/resource.h>

#include "access/heapam.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "catalog/pg_database.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lmgr.h"
#include "storage/lock.h"
#include "storage/procsignal.h"
#include "tcop/tcopprot.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/wait_event.h"

/* By the order of `Worker` in src/pg/workers.blood. */
typedef enum
{
	W_SERVER, W_LAUNCHER, W_RECOVER, W_RECONCILE
}			LaminaWorker;

PGDLLEXPORT void pg_lamina_bgworker_main(Datum arg);
PGDLLEXPORT void pg_lamina_reconcile_launcher_main(Datum arg);
PGDLLEXPORT void pg_lamina_recover_db_main(Datum arg);
PGDLLEXPORT void pg_lamina_reconcile_db_main(Datum arg);

static void
describe(BackgroundWorker *w, const char *name, const char *type, const char *function, int restart)
{
	memset(w, 0, sizeof(*w));
	strlcpy(w->bgw_name, name, BGW_MAXLEN);
	strlcpy(w->bgw_type, type, BGW_MAXLEN);
	strlcpy(w->bgw_library_name, "pg_lamina", sizeof(w->bgw_library_name));
	strlcpy(w->bgw_function_name, function, BGW_MAXLEN);
	w->bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	w->bgw_start_time = BgWorkerStart_ConsistentState;
	w->bgw_restart_time = restart;
}

/* Only a library that is loaded at the start can have workers that are always there. */
void
lamina_register_workers(void)
{
	BackgroundWorker w;

	if (!process_shared_preload_libraries_in_progress)
		return;
	describe(&w, "pg_lamina native engine", "pg_lamina native engine", "pg_lamina_bgworker_main", 1);
	RegisterBackgroundWorker(&w);
	describe(&w, "pg_lamina reconciler", "pg_lamina reconciler launcher", "pg_lamina_reconcile_launcher_main", 2);
	w.bgw_start_time = BgWorkerStart_RecoveryFinished;
	RegisterBackgroundWorker(&w);
}

/* Run the Blood side of a worker, whose last words go to the log. */
static void
work(LaminaWorker kind, Oid database)
{
	CallState	outer;
	ErrorData  *e;

	lamina_call_begins(&outer);
	lamina_work(kind, database);
	e = lamina_call_ends(&outer, NULL);
	if (e != NULL)
		lamina_throw(e);
}

static void
begin_worker(void)
{
	pqsignal(SIGTERM, SignalHandlerForShutdownRequest);
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	BackgroundWorkerUnblockSignals();
}

/* The server has a descriptor for every column of every part. */
static void
raise_open_file_limit(void)
{
	struct rlimit lim;

	if (getrlimit(RLIMIT_NOFILE, &lim) != 0)
		return;
	if (lim.rlim_cur < Min(lim.rlim_max, 65536))
	{
		lim.rlim_cur = Min(lim.rlim_max, 65536);
		if (setrlimit(RLIMIT_NOFILE, &lim) != 0)
			ereport(WARNING, (errmsg("pg_lamina: could not raise RLIMIT_NOFILE")));
	}
}

void
pg_lamina_bgworker_main(Datum arg)
{
	begin_worker();
	BackgroundWorkerInitializeConnection(NULL, NULL, 0);
	raise_open_file_limit();
	work(W_SERVER, InvalidOid);
}

void
pg_lamina_reconcile_launcher_main(Datum arg)
{
	begin_worker();
	BackgroundWorkerInitializeConnection(NULL, NULL, 0);
	work(W_LAUNCHER, InvalidOid);
}

static void
let_go(int code, Datum arg)
{
	LockReleaseSession(DEFAULT_LOCKMETHOD);
}

/* `DROP DATABASE` and copies of a database wait for whoever holds this lock instead of failing because of a worker. */
static bool
hold_database(Oid database, LOCKMODE mode)
{
	static bool registered = false;
	LOCKTAG		tag;

	/* PostgreSQL does not release such locks when a process ends. */
	if (!registered)
		before_shmem_exit(let_go, (Datum) 0);
	registered = true;
	SET_LOCKTAG_OBJECT(tag, InvalidOid, DatabaseRelationId, database, 0);
	return LockAcquire(&tag, mode, true, true) != LOCKACQUIRE_NOT_AVAIL;
}

static void
work_on_database(LaminaWorker kind, Oid database)
{
	begin_worker();
	if (!OidIsValid(database) || !hold_database(database, RowExclusiveLock))
		return;
	BackgroundWorkerInitializeConnectionByOid(database, InvalidOid, 0);
	/* Settings of the database must not change what our statements mean. */
	SetConfigOption("search_path", "pg_catalog, pg_temp", PGC_SUSET, PGC_S_OVERRIDE);
	SetConfigOption("default_transaction_isolation", "read committed", PGC_SUSET, PGC_S_OVERRIDE);
	SetConfigOption("default_transaction_read_only", "off", PGC_SUSET, PGC_S_OVERRIDE);
	work(kind, database);
}

void
pg_lamina_recover_db_main(Datum arg)
{
	work_on_database(W_RECOVER, DatumGetObjectId(arg));
}

void
pg_lamina_reconcile_db_main(Datum arg)
{
	work_on_database(W_RECONCILE, DatumGetObjectId(arg));
}

/* ---- For the Blood side ---- */

/* Wait up to `ms` (-1: for ever) for a signal, and act on it. Returns 0 when the worker should end. */
int32
lamina_idle(int32 ms)
{
	int32		go_on = 1;

	GUARD(-1, {
		int			why = WaitLatch(MyLatch, WL_LATCH_SET | WL_POSTMASTER_DEATH | (ms >= 0 ? WL_TIMEOUT : 0), ms, PG_WAIT_EXTENSION);

		if (why & WL_LATCH_SET)
			ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}
		if (ShutdownRequestPending || (why & WL_POSTMASTER_DEATH))
			go_on = 0;
	});
	return go_on;
}

/* End the query server after a trap in one of its threads. */
void
lamina_quit(void)
{
	ereport(FATAL, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("pg_lamina native engine: a query failed with an internal error"),
					errdetail("The engine starts again. The session whose query it was reports the error.")));
}

/* A transaction of a worker. */
int32
lamina_begin_transaction(void)
{
	GUARD(-1, {
		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
	});
	return 0;
}

/* End it; without `keep` undo it, along with the error that was kept. */
int32
lamina_end_transaction(int32 keep)
{
	if (!keep)
		(void) lamina_forgive();
	GUARD(-1, {
		if (keep)
		{
			PopActiveSnapshot();
			SPI_finish();
			CommitTransactionCommand();
		}
		else
			AbortCurrentTransaction();
		MemoryContextSwitchTo(TopMemoryContext);
		pgstat_report_stat(false);
	});
	return 0;
}

/* The databases of the cluster: how many, then for each its number and whether it accepts connections (u32). */
static void
list_databases(void)
{
	Relation	r = table_open(DatabaseRelationId, AccessShareLock);
	TableScanDesc scan = table_beginscan_catalog(r, 0, NULL);
	StringInfoData out;
	HeapTuple	t;

	initStringInfo(&out);
	while ((t = heap_getnext(scan, ForwardScanDirection)) != NULL)
	{
		Form_pg_database d = (Form_pg_database) GETSTRUCT(t);
		uint32		one[2] = {d->oid, d->datallowconn};

		appendBinaryStringInfoNT(&out, (char *) one, sizeof(one));
	}
	table_endscan(scan);
	table_close(r, AccessShareLock);
	(void) lamina_answer(out.data, out.len);
	pfree(out.data);
}

int64
lamina_databases(void)
{
	int64		n = 0;

	GUARD(-1, {
		StartTransactionCommand();
		list_databases();
		n = lamina_answer_len();
		CommitTransactionCommand();
		MemoryContextSwitchTo(TopMemoryContext);
	});
	return n;
}

/* Workers that this one started, with the databases that it holds for them. */
#define MOST_WORKERS 64
static struct
{
	BackgroundWorkerHandle *handle;
	Oid			database;
}			started[MOST_WORKERS];
static int	started_count = 0;

/* Start a worker for a database. Returns 0 if that is not possible now. */
int32
lamina_start_worker(uint32 database, int32 kind)
{
	int32		ok = 0;

	if (started_count == MOST_WORKERS)
		return 0;
	GUARD(-1, {
		BackgroundWorker w;

		if (hold_database(database, AccessShareLock))
		{
			char		name[BGW_MAXLEN];

			snprintf(name, sizeof(name), "pg_lamina %s db %u", kind == W_RECOVER ? "recover" : "reconcile", database);
			describe(&w, name, kind == W_RECOVER ? "pg_lamina crash recovery worker" : "pg_lamina reconciler worker",
					 kind == W_RECOVER ? "pg_lamina_recover_db_main" : "pg_lamina_reconcile_db_main", BGW_NEVER_RESTART);
			w.bgw_main_arg = ObjectIdGetDatum(database);
			w.bgw_notify_pid = MyProcPid;
			MemoryContextSwitchTo(TopMemoryContext);
			ok = RegisterDynamicBackgroundWorker(&w, &started[started_count].handle);
			if (ok)
				started[started_count++].database = database;
			else
				UnlockSharedObjectForSession(DatabaseRelationId, database, 0, AccessShareLock);
		}
	});
	return ok;
}

/* Wait until all of them are done. */
int32
lamina_wait_for_workers(void)
{
	GUARD(-1, {
		while (started_count > 0)
		{
			int			i = --started_count;

			(void) WaitForBackgroundWorkerShutdown(started[i].handle);
			pfree(started[i].handle);
			UnlockSharedObjectForSession(DatabaseRelationId, started[i].database, 0, AccessShareLock);
		}
	});
	return 0;
}
