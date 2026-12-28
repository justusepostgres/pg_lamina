/* Settings, and what the Blood side asks about the server. */
#include "bridge.h"

#include <unistd.h>

#include "access/xact.h"
#include "access/xlog.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "utils/guc.h"
#include "utils/timestamp.h"

static int	storage_compression = 0;
static int	storage_format = 0;
static int	query_workers = 0;
static int	reconcile_interval_ms = 1000;
static int	block_cache_mb = 0;
static int	generic_max_memory_mb = 2048;
static bool dict_code_counts = true;
static int	sql_dialect = 0;

static const struct config_enum_entry compressions[] = {{"zstd", 0, false}, {"lz4", 1, false}, {NULL, 0, false}};
static const struct config_enum_entry formats[] = {{"auto", 0, false}, {"v1", 1, false}, {"v2", 2, false}, {NULL, 0, false}};
static const struct config_enum_entry dialects[] = {{"clickhouse", 0, false}, {"postgres", 1, false}, {NULL, 0, false}};

static bool
check_storage_format(int *value, void **extra, GucSource source)
{
	if (*value != 1)
		return true;
	GUC_check_errmsg("lamina.storage_format = 'v1' is unsupported; Format v1 was removed in 0.4.0 (use 'auto' or 'v2')");
	return false;
}

void
lamina_define_settings(void)
{
	DefineCustomEnumVariable("lamina.storage_compression", "Compression codec for columnar storage",
							 "Selects zstd or lz4 for Format v2 storage.",
							 &storage_compression, 0, compressions, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomEnumVariable("lamina.storage_format", "Storage format version for new tables",
							 "Selects Format v2 native columnar storage ('auto' or 'v2'; 'v1' removed).",
							 &storage_format, 0, formats, PGC_USERSET, 0, check_storage_format, NULL, NULL);
	DefineCustomIntVariable("lamina.query_workers", "Worker threads per analytical query (0 = auto-detect CPU cores)",
							"Sets parallelism for native columnar scans and aggregations.",
							&query_workers, 0, 0, 256, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("lamina.block_cache_mb", "Decompressed columnar block cache size in MiB (0 = auto, -1 = disabled)",
							"In-memory cache of decompressed Format v2 blocks held by the native engine worker. "
							"Auto sizes to 35% of effective RAM (256 MiB to 128 GiB), 20% between 3 and 6 GiB, disabled below 3 GiB.",
							&block_cache_mb, 0, -1, 262144,
							process_shared_preload_libraries_in_progress ? PGC_POSTMASTER : PGC_SIGHUP, GUC_UNIT_MB, NULL, NULL, NULL);
	DefineCustomIntVariable("lamina.reconcile_interval_ms", "Background auto-reconcile polling interval in milliseconds (0 = disabled)",
							"Controls how often the pg_lamina reconciler background worker checks for dirty heap tables.",
							&reconcile_interval_ms, 1000, 0, 3600000, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomEnumVariable("lamina.sql_dialect", "SQL dialect for lamina.query (clickhouse or postgres)",
							 "Controls SQL parsing and function/NULL-ordering semantics in lamina.query.",
							 &sql_dialect, 0, dialects, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("lamina.generic_max_memory_mb", "Maximum memory budget in MiB for generic analytical queries (0 = unlimited)",
							"Caps in-memory operator buffers in exec_v2::generic without OOM or backend crashes.",
							&generic_max_memory_mb, 2048, 0, 262144, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("lamina.dict_code_counts", "Store and use per-dictionary-value row counts (default on)",
							 "When off, Format v2 dictionaries omit per-code row counts and top-code summaries at load time, "
							 "and queries scan rows instead of answering from stored value counts.",
							 &dict_code_counts, true, PGC_USERSET, 0, NULL, NULL, NULL);
}

/* Numbers by the order of `Fact` in src/pg/backend.blood. */
int64
lamina_fact(int32 which)
{
	switch (which)
	{
		case 0: return MyDatabaseId;
		case 1: return GetCurrentSubTransactionId();
		case 2: return MyProcPid;
		case 3: return superuser();
		case 4: return IsolationUsesXactSnapshot();
		case 5: return RecoveryInProgress();
		case 6: return storage_compression;
		case 7: return storage_format;
		case 8: return query_workers;
		case 9: return reconcile_interval_ms;
		case 10: return block_cache_mb;
		case 11: return generic_max_memory_mb;
		case 12: return dict_code_counts;
		case 13: return sql_dialect;
		case 14: return PgStartTime + (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * USECS_PER_DAY;
		case 15: return geteuid();
		case 16: return GetDatabaseEncoding() == PG_UTF8;
		default: return 0;
	}
}

int32
lamina_is_backend(int32 pid)
{
	return pid > 0 && (pid == MyProcPid || (MyProc != NULL && BackendPidGetProc(pid) != NULL));
}

int64
lamina_data_directory(void)
{
	return lamina_answer(DataDir, strlen(DataDir));
}
