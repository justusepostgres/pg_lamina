/* The functions that SQL calls. Their arguments go to Blood as text and their results come back as text. */
#include "bridge.h"

#include "catalog/pg_authid.h"
#include "catalog/pg_type.h"
#include "commands/event_trigger.h"
#include "commands/trigger.h"
#include "executor/spi.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/tuplestore.h"

PG_MODULE_MAGIC;

extern void lamina_set_trigger(TriggerData *t);

void		_PG_init(void);

void
_PG_init(void)
{
	lamina_define_settings();
	lamina_install_hooks();
	lamina_register_workers();
}

static void
put_text(StringInfo out, Oid type, Datum d)
{
	Oid			output;
	bool		varlena;
	char	   *s;

	getTypeOutputInfo(type, &output, &varlena);
	s = OidOutputFunctionCall(output, d);
	put_cell(out, s, strlen(s));
	pfree(s);
}

/* An array is a cell that holds cells. */
static void
put_argument(StringInfo out, Oid type, Datum d)
{
	Oid			element = get_element_type(type);
	StringInfoData inner;
	Datum	   *items;
	bool	   *nulls;
	int			n;

	if (element == InvalidOid)
	{
		/* A regclass as its number. */
		put_text(out, type == REGCLASSOID ? OIDOID : type, d);
		return;
	}
	deconstruct_array_builtin(DatumGetArrayTypeP(d), element, &items, &nulls, &n);
	initStringInfo(&inner);
	for (int i = 0; i < n; i++)
		if (nulls[i])
			put_cell(&inner, NULL, 0);
		else
			put_text(&inner, element, items[i]);
	put_cell(out, inner.data, inner.len);
	pfree(inner.data);
}

/* Call into Blood with `args` and throw whatever went wrong there. Returns what it gave back. */
StringInfoData
call_blood(LaminaFunction f, StringInfo args)
{
	MemoryContext old = CurrentMemoryContext;
	CallState	outer;
	StringInfoData gave;
	ErrorData  *e;

	SPI_connect();
	lamina_call_begins(&outer);
	lamina_call(f, (const uint8_t *) args->data, args->len);
	MemoryContextSwitchTo(old);
	e = lamina_call_ends(&outer, &gave);
	if (e != NULL)
		lamina_throw(e);
	SPI_finish();
	MemoryContextSwitchTo(old);
	return gave;
}

/* The next cell of a result: its text, or NULL. */
char *
next_cell(StringInfo in)
{
	int32		n;
	char	   *s;

	memcpy(&n, in->data + in->cursor, 4);
	in->cursor += 4;
	if (n < 0)
		return NULL;
	s = pnstrdup(in->data + in->cursor, n);
	in->cursor += n;
	return s;
}

static Datum
read_value(char *s, Oid type, int32 typmod, bool *is_null)
{
	Oid			input;
	Oid			param;

	*is_null = s == NULL;
	if (s == NULL)
		return (Datum) 0;
	getTypeInputInfo(type, &input, &param);
	return OidInputFunctionCall(input, s, param, typmod);
}

static Datum
return_set(FunctionCallInfo fcinfo, StringInfo in)
{
	ReturnSetInfo *info = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	desc;

	InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC | MAT_SRF_BLESS);
	desc = info->setDesc;
	while (in->cursor < in->len)
	{
		Datum		values[MaxTupleAttributeNumber];
		bool		nulls[MaxTupleAttributeNumber];

		for (int c = 0; c < desc->natts; c++)
			values[c] = read_value(next_cell(in), TupleDescAttr(desc, c)->atttypid, TupleDescAttr(desc, c)->atttypmod, &nulls[c]);
		tuplestore_putvalues(info->setResult, desc, values, nulls);
	}
	return (Datum) 0;
}

/* Return each object of a JSON array as a row. */
static Datum
return_objects(FunctionCallInfo fcinfo, StringInfo in)
{
	ReturnSetInfo *info = (ReturnSetInfo *) fcinfo->resultinfo;
	Jsonb	   *all = DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum(in->data)));
	JsonbIterator *it = JsonbIteratorInit(&all->root);
	JsonbValue	v;
	JsonbIteratorToken token = JsonbIteratorNext(&it, &v, false);

	InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC | MAT_SRF_BLESS);
	while ((token = JsonbIteratorNext(&it, &v, true)) == WJB_ELEM)
	{
		Datum		value = PointerGetDatum(JsonbValueToJsonb(&v));
		bool		is_null = false;

		tuplestore_putvalues(info->setResult, info->setDesc, &value, &is_null);
	}
	return (Datum) 0;
}

static Datum
invoke(LaminaFunction f, FunctionCallInfo fcinfo)
{
	StringInfoData args;
	StringInfoData out;
	Oid			returns;
	Datum		d;
	bool		is_null;

	initStringInfo(&args);
	for (int i = 0; i < PG_NARGS(); i++)
		if (PG_ARGISNULL(i))
			put_cell(&args, NULL, 0);
		else
			put_argument(&args, get_fn_expr_argtype(fcinfo->flinfo, i), PG_GETARG_DATUM(i));
	out = call_blood(f, &args);
	if (f == F_QUERY)
		return return_objects(fcinfo, &out);
	if (fcinfo->flinfo->fn_retset)
		return return_set(fcinfo, &out);
	returns = get_func_rettype(fcinfo->flinfo->fn_oid);
	if (out.len == 0)
		PG_RETURN_NULL();
	d = read_value(next_cell(&out), returns, -1, &is_null);
	if (is_null)
		PG_RETURN_NULL();
	return d;
}

#define SQL_FUNCTION(name, number) \
	PG_FUNCTION_INFO_V1(name##_wrapper); \
	Datum name##_wrapper(PG_FUNCTION_ARGS) { return invoke(number, fcinfo); }

SQL_FUNCTION(convert_table, F_CONVERT)
SQL_FUNCTION(convert_table_sorted, F_CONVERT_SORTED)
SQL_FUNCTION(append_table, F_APPEND)
SQL_FUNCTION(compact_table, F_COMPACT)
SQL_FUNCTION(flush_table, F_FLUSH)
SQL_FUNCTION(reconcile_table, F_RECONCILE)
SQL_FUNCTION(reconcile_all, F_RECONCILE_ALL)
SQL_FUNCTION(ingest_parquet, F_INGEST_PARQUET)
SQL_FUNCTION(query, F_QUERY)
SQL_FUNCTION(profile_query, F_PROFILE)
SQL_FUNCTION(explain, F_EXPLAIN)
SQL_FUNCTION(create_foreign_table, F_CREATE_FOREIGN_TABLE)
SQL_FUNCTION(set_partition_by, F_SET_PARTITION)
SQL_FUNCTION(list_partitions, F_LIST_PARTITIONS)
SQL_FUNCTION(drop_partition, F_DROP_PARTITION)
SQL_FUNCTION(detach_partition, F_DETACH_PARTITION)
SQL_FUNCTION(truncate_partition, F_TRUNCATE_PARTITION)
SQL_FUNCTION(compact_partition, F_COMPACT_PARTITION)
SQL_FUNCTION(create_projection, F_CREATE_PROJECTION)
SQL_FUNCTION(drop_projection, F_DROP_PROJECTION)
SQL_FUNCTION(list_projections, F_LIST_PROJECTIONS)
SQL_FUNCTION(refresh_projection, F_REFRESH_PROJECTION)

/* Triggers and event triggers. */

/* What notices changes must work for every user who makes them, without running operators or functions of that user.
 * An error restores the user and the settings by itself. */
StringInfoData
call_blood_as_superuser(LaminaFunction f, StringInfo args)
{
	StringInfoData gave;
	Oid			user;
	int			context;
	int			settings;

	GetUserIdAndSecContext(&user, &context);
	settings = NewGUCNestLevel();
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, context | SECURITY_LOCAL_USERID_CHANGE);
	(void) set_config_option("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
	gave = call_blood(f, args);
	AtEOXact_GUC(false, settings);
	SetUserIdAndSecContext(user, context);
	return gave;
}

void
put_number(StringInfo out, int64 n)
{
	char		s[24];

	put_cell(out, s, snprintf(s, sizeof(s), INT64_FORMAT, n));
}

/* Functions of 0.3 that its SQL scripts still declare, on the way to a newer version. */
#define REMOVED(name, message) \
	PG_FUNCTION_INFO_V1(name##_wrapper); \
	Datum name##_wrapper(PG_FUNCTION_ARGS) \
	{ \
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("lamina." #name " was removed in 0.4.0" message))); \
		PG_RETURN_NULL(); \
	}

REMOVED(attach_staging_table, "; heap changes are tracked automatically")
REMOVED(detach_staging_table, "")
REMOVED(ingest_csv, "; use lamina.ingest_parquet")
REMOVED(ingest_tsv, "; use lamina.ingest_parquet")

PG_FUNCTION_INFO_V1(_ingest_trigger_wrapper);
Datum
_ingest_trigger_wrapper(PG_FUNCTION_ARGS)
{
	TriggerData *t = (TriggerData *) fcinfo->context;
	StringInfoData args;

	if (!CALLED_AS_TRIGGER(fcinfo))
		ereport(ERROR, (errmsg("_ingest_trigger must be called as a trigger")));
	if (t->tg_trigger->tgnargs < 1)
		ereport(ERROR, (errmsg("missing table_id trigger argument")));
	initStringInfo(&args);
	put_cell(&args, t->tg_trigger->tgargs[0], strlen(t->tg_trigger->tgargs[0]));
	put_cell(&args, TRIGGER_FIRED_BY_INSERT(t->tg_event) ? "insert" : "other", TRIGGER_FIRED_BY_INSERT(t->tg_event) ? 6 : 5);
	put_number(&args, RelationGetRelid(t->tg_relation));
	put_number(&args, t->tg_relation->rd_rel->relfilenode);
	if (t->tg_trigger->tgnewtable)
		put_cell(&args, t->tg_trigger->tgnewtable, strlen(t->tg_trigger->tgnewtable));
	else
		put_cell(&args, NULL, 0);
	lamina_set_trigger(t);
	call_blood(F_HEAP_CHANGED, &args);
	lamina_set_trigger(NULL);
	return PointerGetDatum(NULL);
}

/* After a row of lamina.tables is gone. */
PG_FUNCTION_INFO_V1(_cleanup_table_trigger_wrapper);
Datum
_cleanup_table_trigger_wrapper(PG_FUNCTION_ARGS)
{
	static const char *const columns[] = {"id", "source_relid", "source_name", "delta_table"};
	TriggerData *t = (TriggerData *) fcinfo->context;
	StringInfoData args;

	if (!CALLED_AS_TRIGGER(fcinfo) || !TRIGGER_FIRED_BY_DELETE(t->tg_event))
		return PointerGetDatum(NULL);
	initStringInfo(&args);
	for (int i = 0; i < lengthof(columns); i++)
	{
		int			n = SPI_fnumber(RelationGetDescr(t->tg_relation), columns[i]);
		char	   *v = n > 0 ? SPI_getvalue(t->tg_trigtuple, RelationGetDescr(t->tg_relation), n) : NULL;

		put_cell(&args, v, v ? strlen(v) : 0);
	}
	call_blood(F_TABLE_DELETED, &args);
	return PointerGetDatum(NULL);
}

PG_FUNCTION_INFO_V1(_cleanup_tables_truncate_trigger_wrapper);
Datum
_cleanup_tables_truncate_trigger_wrapper(PG_FUNCTION_ARGS)
{
	StringInfoData args;

	initStringInfo(&args);
	call_blood(F_TABLES_TRUNCATED, &args);
	return PointerGetDatum(NULL);
}

void
lamina_heap_dropped(Oid relation)
{
	StringInfoData args;

	initStringInfo(&args);
	put_number(&args, relation);
	call_blood_as_superuser(F_HEAP_DROPPED, &args);
}

void
lamina_catalog_dropped(void)
{
	StringInfoData args;

	initStringInfo(&args);
	call_blood_as_superuser(F_CATALOG_DROPPED, &args);
}

/* Loading the library is all this has to do. */
PG_FUNCTION_INFO_V1(_ensure_loaded_wrapper);
Datum
_ensure_loaded_wrapper(PG_FUNCTION_ARGS)
{
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(_table_rewrite_trigger_wrapper);
Datum
_table_rewrite_trigger_wrapper(PG_FUNCTION_ARGS)
{
	StringInfoData args;

	if (!CALLED_AS_EVENT_TRIGGER(fcinfo) || !lamina_catalog_is_ready())
		PG_RETURN_VOID();
	initStringInfo(&args);
	call_blood_as_superuser(F_TABLE_REWRITTEN, &args);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(_ddl_command_end_trigger_wrapper);
Datum
_ddl_command_end_trigger_wrapper(PG_FUNCTION_ARGS)
{
	StringInfoData args;

	if (!CALLED_AS_EVENT_TRIGGER(fcinfo) || !lamina_catalog_is_ready())
		PG_RETURN_VOID();
	initStringInfo(&args);
	call_blood_as_superuser(F_DDL_ENDED, &args);
	PG_RETURN_VOID();
}
