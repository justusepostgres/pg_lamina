/* What the C side offers to the Blood side and the other way round.
 *
 * PostgreSQL reports errors by longjmp, which must not cross Blood frames. So every function that Blood calls catches
 * errors, keeps the first one and returns a negative number; Blood then returns to C, which throws it again. */
#ifndef PG_LAMINA_BRIDGE_H
#define PG_LAMINA_BRIDGE_H

#include "postgres.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "lib/stringinfo.h"

#include "lamina.h" /* made by blood build --emit-header */

/* `GUARD(failed_result, statement)` runs a statement that may throw. On an error the function returns `failed_result`. */
#define GUARD(failed_result, ...) \
	do { \
		MemoryContext guard_context = CurrentMemoryContext; \
		if (lamina_has_error()) \
			return (failed_result); \
		lamina_hear_signals(); \
		PG_TRY(); \
		{ \
			__VA_ARGS__; \
		} \
		PG_CATCH(); \
		{ \
			MemoryContextSwitchTo(guard_context); \
			lamina_keep_error(); \
			lamina_ignore_signals(); \
			return (failed_result); \
		} \
		PG_END_TRY(); \
		lamina_ignore_signals(); \
	} while (0)

/* Blood's threads must not run PostgreSQL's signal handlers. They inherit the mask of the thread that starts them, so
 * signals wait while Blood runs, except during its calls to C. */
extern void lamina_ignore_signals(void);
extern void lamina_hear_signals(void);

/* sql.c */
extern bool lamina_has_error(void);
extern void lamina_keep_error(void);

/* The query that `lamina_read` reads, and the rows that it has fetched but not handed out yet. */
typedef struct
{
	Portal		portal;
	SPITupleTable *fetched;
	uint64		count;
	uint64		next;
}			Reading;

/* Who we were before `lamina_become_owner`. */
typedef struct
{
	Oid			user;
	int			context;
	int			settings;
}			Identity;

/* What belongs to one call into Blood. A statement of a call can fire a trigger that makes another call. */
typedef struct
{
	ErrorData  *first_error;
	char	   *own_error;
	StringInfoData answer;
	StringInfoData result;
	Reading		reading;
	Identity	ourselves;
}			CallState;

/* Every call into Blood is between these two. The end returns what went wrong (or NULL) and, in the caller's memory,
 * what the call gave back. It throws only when there is no memory for that. */
extern void lamina_call_begins(CallState *outer);
extern ErrorData *lamina_call_ends(const CallState *outer, StringInfo gave);
extern void lamina_throw(ErrorData *e);
extern int64 lamina_answer(const char *data, size_t len);
extern int64 lamina_answer_len(void);
extern int64 lamina_forgive(void);
extern void put_cell(StringInfo out, const char *data, int len);

/* transaction.c */
extern void lamina_watch_transactions(void);

/* hooks.c */
extern void lamina_install_hooks(void);
extern bool lamina_catalog_is_ready(void);

/* workers.c */
extern void lamina_register_workers(void);

/* pg_lamina.c */
/* Numbers by the order of `Function` in src/pg/functions.blood. */
typedef enum
{
	F_CONVERT, F_CONVERT_SORTED, F_APPEND, F_COMPACT, F_FLUSH, F_RECONCILE, F_RECONCILE_ALL, F_INGEST_PARQUET, F_QUERY,
	F_PROFILE, F_EXPLAIN, F_CREATE_FOREIGN_TABLE, F_SET_PARTITION, F_LIST_PARTITIONS, F_DROP_PARTITION,
	F_DETACH_PARTITION, F_TRUNCATE_PARTITION, F_COMPACT_PARTITION, F_CREATE_PROJECTION, F_DROP_PROJECTION,
	F_LIST_PROJECTIONS, F_REFRESH_PROJECTION, F_HEAP_CHANGED, F_TABLE_DELETED, F_TABLES_TRUNCATED, F_TABLE_REWRITTEN,
	F_DDL_ENDED, F_HEAP_DROPPED, F_CATALOG_DROPPED, F_CHECK_FOREIGN, F_BEGIN_SCAN, F_END_SCAN
}			LaminaFunction;

/* Call into Blood with `args` and throw whatever went wrong there. Returns the cells it gave back. */
extern StringInfoData call_blood(LaminaFunction f, StringInfo args);
extern StringInfoData call_blood_as_superuser(LaminaFunction f, StringInfo args);
extern char *next_cell(StringInfo in);
extern void put_number(StringInfo out, int64 n);
extern void lamina_heap_dropped(Oid relation);
extern void lamina_catalog_dropped(void);

/* settings.c */
extern void lamina_define_settings(void);

#endif
