/* Lamina tables in ordinary SQL: the foreign data wrapper. PostgreSQL still checks every condition itself; the ones that
 * the Blood side understands only keep it from seeing most rows that fail. */
#include "bridge.h"
#include "conditions.h"
#include "reader.h"

#include "access/htup_details.h"
#include "access/reloptions.h"
#include "access/sysattr.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/pg_foreign_table.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/explain.h"
#if PG_VERSION_NUM >= 180000
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#endif
#include "executor/executor.h"
#include "foreign/fdwapi.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/planmain.h"
#include "optimizer/restrictinfo.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/timestamp.h"
#include "varatt.h"

#define DAYS_TO_UNIX 10957
#define MICROS_TO_UNIX INT64CONST(946684800000000)

/* ---- Options and access ---- */

static char *
table_of(Oid foreign_table)
{
	ListCell   *cell;

	foreach(cell, GetForeignTable(foreign_table)->options)
	{
		DefElem    *option = lfirst(cell);

		if (strcmp(option->defname, "table_name") == 0)
			return defGetString(option);
	}
	ereport(ERROR, (errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND), errmsg("foreign table is missing required option \"table_name\"")));
}

/* The first arguments of every call about a foreign table: the table, who wants it, and whether that is a superuser. */
static void
put_table(StringInfo args, const char *table, Oid owner)
{
	put_cell(args, table, strlen(table));
	put_number(args, owner);
	put_cell(args, superuser_arg(owner) ? "t" : "f", 1);
}

/* The columns of a foreign table as a cell that holds three cells for each. */
static void
put_columns(StringInfo args, TupleDesc desc)
{
	StringInfoData all;

	initStringInfo(&all);
	for (int i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(desc, i);

		if (a->attisdropped)
			continue;
		put_cell(&all, NameStr(a->attname), strlen(NameStr(a->attname)));
		put_number(&all, a->atttypid);
		put_number(&all, a->atttypmod);
	}
	put_cell(args, all.data, all.len);
}

PG_FUNCTION_INFO_V1(fdw_validator_wrapper);
Datum
fdw_validator_wrapper(PG_FUNCTION_ARGS)
{
	List	   *options = untransformRelOptions(PG_GETARG_DATUM(0));
	bool		is_table = PG_GETARG_OID(1) == ForeignTableRelationId;
	char	   *table = NULL;
	ListCell   *cell;
	StringInfoData args;

	foreach(cell, options)
	{
		DefElem    *option = lfirst(cell);
		char	   *s;

		if (!is_table || strcmp(option->defname, "table_name") != 0)
			ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_OPTION_NAME), errmsg("invalid option \"%s\"", option->defname)));
		if (table != NULL)
			ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR), errmsg("option \"table_name\" provided more than once")));
		table = defGetString(option);
		for (s = table; *s && isspace((unsigned char) *s); s++)
			;
		if (*s == '\0')
			ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE), errmsg("option \"table_name\" must not be empty")));
	}
	if (!is_table)
		PG_RETURN_VOID();
	if (table == NULL)
		ereport(ERROR, (errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND), errmsg("lamina_fdw requires option \"table_name\"")));
	initStringInfo(&args);
	put_table(&args, table, GetUserId());
	put_cell(&args, NULL, 0);
	if (!superuser())
		(void) call_blood_as_superuser(F_CHECK_FOREIGN, &args);
	PG_RETURN_VOID();
}

/* ---- Planning ---- */

static void
get_size(PlannerInfo *root, RelOptInfo *rel, Oid foreign_table)
{
	Relation	r = table_open(foreign_table, NoLock);
	StringInfoData args;
	StringInfoData gave;
	double		rows;

	initStringInfo(&args);
	put_table(&args, table_of(foreign_table), r->rd_rel->relowner);
	put_columns(&args, RelationGetDescr(r));
	table_close(r, NoLock);
	gave = call_blood_as_superuser(F_CHECK_FOREIGN, &args);
	rows = strtod(next_cell(&gave), NULL);
	rows = Max(rows, 0);
	rel->tuples = rows;
	rel->pages = (BlockNumber) Min(Max(rows / 100, 1), MaxBlockNumber);
	rel->rows = rows == 0 ? 0 : clamp_row_est(rows * clauselist_selectivity(root, rel->baserestrictinfo, 0, JOIN_INNER, NULL));
}

static void
get_paths(PlannerInfo *root, RelOptInfo *rel, Oid foreign_table)
{
	Cost		startup = 10;
	Cost		total = startup + rel->rows * 0.01;

	add_path(rel, (Path *) create_foreignscan_path(root, rel, NULL, rel->rows,
#if PG_VERSION_NUM >= 180000
												   0,
#endif
												   startup, total, NIL, rel->lateral_relids, NULL, NIL, NIL));
}

static ForeignScan *
get_plan(PlannerInfo *root, RelOptInfo *rel, Oid foreign_table, ForeignPath *best, List *targets, List *clauses, Plan *outer)
{
	List	   *conditions = extract_actual_clauses(clauses, false);
	Relation	r = table_open(foreign_table, NoLock);
	TupleDesc	desc = RelationGetDescr(r);
	Bitmapset  *used = NULL;
	List	   *columns = NIL;
	bool		all;

	pull_varattnos((Node *) rel->reltarget->exprs, rel->relid, &used);
	pull_varattnos((Node *) conditions, rel->relid, &used);
	all = bms_is_member(InvalidAttrNumber - FirstLowInvalidHeapAttributeNumber, used);
	for (int i = 1; i <= desc->natts; i++)
		if (!TupleDescAttr(desc, i - 1)->attisdropped && (all || bms_is_member(i - FirstLowInvalidHeapAttributeNumber, used)))
			columns = lappend_int(columns, i);
	table_close(r, NoLock);
	return make_foreignscan(targets, conditions, rel->relid, NIL, list_make2(makeString(table_of(foreign_table)), columns), NIL, NIL, outer);
}

/* ---- Scanning ---- */

/* Where to put a column, and memory that is used again for every row's text. */
typedef struct
{
	int			attribute;
	Oid			type;
	int32		typmod;
	Oid			collation;
	char	   *text;
	size_t		room;
}			ScanColumn;

typedef struct
{
	Reader	   *reader;
	bool		is_open;
	int64		table;			/* to end the scan with */
	char	   *projection;
	int			count;
	ScanColumn *columns;
	const ReaderColumn *batch;
	uint64		rows;
	uint64		row;
	bool		is_first;		/* the batch at hand is the query's first */
	char	   *query;			/* the last one asked, or NULL */
	bool		is_exact;		/* it has all of PostgreSQL's conditions */
	bool		has_conditions;
	MemoryContext memory;		/* for values of one row, and for the text of queries */
	MemoryContext lasting;
}			LaminaScan;

static void
scan_is_gone(void *arg)
{
	LaminaScan *s = arg;

	if (s->reader != NULL)
		reader_close(s->reader);
	s->reader = NULL;
}

/* The scan as a query. Unless it `runs`, values that the plan computes are left out. */
static char *
write_query(ForeignScanState *node, bool runs, bool speculative)
{
	LaminaScan *s = node->fdw_state;
	ForeignScan *plan = (ForeignScan *) node->ss.ps.plan;
	EState	   *state = node->ss.ps.state;
	TupleDesc	desc = RelationGetDescr(node->ss.ss_currentRelation);
	StringInfoData q;
	StringInfoData conditions;
	ConditionContext cx = {
		.relid = plan->scan.scanrelid, .columns = desc, .params = state->es_param_list_info,
		.execution = runs ? node->ss.ps.ps_ExprContext : NULL,
		.computed = state->es_plannedstmt ? list_length(state->es_plannedstmt->paramExecTypes) : 0,
		.speculative = speculative
	};

	initStringInfo(&q);
	appendStringInfoString(&q, "SELECT ");
	for (int i = 0; i < s->count; i++)
	{
		if (i > 0)
			appendStringInfoString(&q, ", ");
		put_quoted(&q, NameStr(TupleDescAttr(desc, s->columns[i].attribute)->attname));
	}
	if (s->count == 0)
		appendStringInfoChar(&q, '1');
	appendStringInfoString(&q, " FROM ");
	put_quoted(&q, strVal(linitial(plan->fdw_private)));
	initStringInfo(&conditions);
	s->is_exact = put_conditions(&conditions, plan->scan.plan.qual, &cx);
	s->has_conditions = conditions.len > 0;
	if (s->has_conditions)
		appendStringInfo(&q, " WHERE %s", conditions.data);
	return q.data;
}

/* Find the table's files and keep them until the end of the scan. */
static void
open_scan(ForeignScanState *node, bool speculative)
{
	LaminaScan *s = node->fdw_state;
	Relation	r = node->ss.ss_currentRelation;
	ForeignScan *plan = (ForeignScan *) node->ss.ps.plan;
	char	   *query = write_query(node, false, speculative);
	MemoryContext old;
	StringInfoData args;
	StringInfoData gave;
	char	   *cell;

	initStringInfo(&args);
	put_table(&args, strVal(linitial(plan->fdw_private)), r->rd_rel->relowner);
	put_columns(&args, RelationGetDescr(r));
	put_cell(&args, query, strlen(query));
	gave = call_blood_as_superuser(F_BEGIN_SCAN, &args);
	s->table = strtoll(next_cell(&gave), NULL, 10);
	s->is_open = true;
	cell = next_cell(&gave);
	old = MemoryContextSwitchTo(s->lasting);
	s->projection = cell ? pstrdup(cell) : NULL;
	MemoryContextSwitchTo(old);
	s->reader = reader_open(next_cell(&gave), s->count);
}

/* Ask for the rows that pass the conditions with the values they have now. */
static void
ask(ForeignScanState *node, bool runs, bool explain)
{
	LaminaScan *s = node->fdw_state;
	MemoryContext old;
	char	   *query;

	MemoryContextReset(s->memory);
	old = MemoryContextSwitchTo(s->memory);
	query = write_query(node, runs, explain);
	MemoryContextSwitchTo(old);
	s->row = 0;
	/* The inner side of a join is often read again and again, and a small one is still there. */
	if (!explain && s->query != NULL && s->is_first && strcmp(query, s->query) == 0)
		return;
	if (s->query != NULL)
		pfree(s->query);
	s->query = NULL;
	reader_ask(s->reader, query, explain);
	s->rows = reader_batch(s->reader, &s->batch);
	s->is_first = true;
	if (!explain)
		s->query = MemoryContextStrdup(s->lasting, query);
}

static void
begin_scan(ForeignScanState *node, int flags)
{
	LaminaScan *s = palloc0(sizeof(LaminaScan));
	List	   *columns = lsecond(((ForeignScan *) node->ss.ps.plan)->fdw_private);
	TupleDesc	desc = RelationGetDescr(node->ss.ss_currentRelation);
	MemoryContextCallback *end = palloc0(sizeof(MemoryContextCallback));

	node->fdw_state = s;
	s->lasting = CurrentMemoryContext;
	s->memory = AllocSetContextCreate(CurrentMemoryContext, "lamina scan", ALLOCSET_SMALL_SIZES);
	s->count = list_length(columns);
	s->columns = palloc0(sizeof(ScanColumn) * Max(s->count, 1));
	for (int i = 0; i < s->count; i++)
	{
		Form_pg_attribute a = TupleDescAttr(desc, list_nth_int(columns, i) - 1);

		s->columns[i] = (ScanColumn) {.attribute = a->attnum - 1, .type = a->atttypid, .typmod = a->atttypmod, .collation = a->attcollation};
	}
	/* Also after an error the thread has to end. */
	end->func = scan_is_gone;
	end->arg = s;
	MemoryContextRegisterResetCallback(CurrentMemoryContext, end);
	if (!(flags & EXEC_FLAG_EXPLAIN_ONLY))
		open_scan(node, false);
}

static Datum
text_value(ScanColumn *c, const char *data, size_t len, MemoryContext lasting, MemoryContext memory)
{
	Datum		d;

	if (len + VARHDRSZ > c->room)
	{
		if (len + VARHDRSZ > MaxAllocSize)
			ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("text of %zu bytes is too long", len)));
		c->room = Min(Max((len + VARHDRSZ) * 2, 256), MaxAllocSize);
		if (c->text != NULL)
			pfree(c->text);
		c->text = NULL;
		c->text = MemoryContextAlloc(lasting, c->room);
	}
	SET_VARSIZE(c->text, len + VARHDRSZ);
	memcpy(VARDATA(c->text), data, len);
	d = PointerGetDatum(c->text);
	/* The foreign table's columns can be shorter than those of the table. */
	if (c->typmod > VARHDRSZ && (c->type == BPCHAROID || (c->type == VARCHAROID && len > c->typmod - VARHDRSZ)))
	{
		MemoryContext old = MemoryContextSwitchTo(memory);

		d = DirectFunctionCall3Coll(c->type == BPCHAROID ? bpchar : varchar, c->collation, d, Int32GetDatum(c->typmod), BoolGetDatum(true));
		MemoryContextSwitchTo(old);
	}
	return d;
}

static Datum
value_of(LaminaScan *s, ScanColumn *c, const ReaderColumn *in, uint64 row)
{
	switch (c->type)
	{
		case BOOLOID: return BoolGetDatum(in->ints[row] != 0);
		case INT2OID: return Int16GetDatum((int16) in->ints[row]);
		case INT4OID: return Int32GetDatum((int32) in->ints[row]);
		case INT8OID: return Int64GetDatum(in->ints[row]);
		case FLOAT8OID: return Float8GetDatum(in->floats[row]);
		case DATEOID:
			if (in->ints[row] < (int64) PG_INT32_MIN + DAYS_TO_UNIX)
				ereport(ERROR, (errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE), errmsg("date out of PostgreSQL range")));
			return DateADTGetDatum((DateADT) (in->ints[row] - DAYS_TO_UNIX));
		case TIMESTAMPOID:
			if (in->ints[row] < PG_INT64_MIN + MICROS_TO_UNIX)
				ereport(ERROR, (errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE), errmsg("timestamp out of PostgreSQL range")));
			return TimestampGetDatum(in->ints[row] - MICROS_TO_UNIX);
		default:
			return text_value(c, (const char *) in->text + in->offsets[row], in->offsets[row + 1] - in->offsets[row], s->lasting, s->memory);
	}
}

static TupleTableSlot *
iterate_scan(ForeignScanState *node)
{
	LaminaScan *s = node->fdw_state;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;
	int			natts = slot->tts_tupleDescriptor->natts;

	ExecClearTuple(slot);
	if (s->query == NULL)
		ask(node, true, false);
	while (s->row >= s->rows)
	{
		if (s->rows == 0 || reader_is_last(s->reader))
			return slot;
		reader_advance(s->reader);
		s->rows = reader_batch(s->reader, &s->batch);
		s->row = 0;
		s->is_first = false;
	}
	MemoryContextReset(s->memory);
	memset(slot->tts_values, 0, sizeof(Datum) * natts);
	memset(slot->tts_isnull, true, sizeof(bool) * natts);
	for (int i = 0; i < s->count; i++)
	{
		const ReaderColumn *in = &s->batch[i];
		int			to = s->columns[i].attribute;

		if (in->nulls != NULL && in->nulls[s->row])
			continue;
		slot->tts_values[to] = value_of(s, &s->columns[i], in, s->row);
		slot->tts_isnull[to] = false;
	}
	s->row++;
	return ExecStoreVirtualTuple(slot);
}

static void
rescan(ForeignScanState *node)
{
	LaminaScan *s = node->fdw_state;

	if (s->query != NULL)
		ask(node, true, false);
}

static void
end_scan(ForeignScanState *node)
{
	LaminaScan *s = node->fdw_state;
	StringInfoData args;

	if (s == NULL)
		return;
	scan_is_gone(s);
	if (!s->is_open || !IsTransactionState())
		return;
	s->is_open = false;
	initStringInfo(&args);
	put_number(&args, s->table);
	(void) call_blood_as_superuser(F_END_SCAN, &args);
}

static void
explain_scan(ForeignScanState *node, ExplainState *es)
{
	LaminaScan *s = node->fdw_state;
	const ReaderPlan *p;
	bool		only_counts;
	bool		is_exact;

	if (!s->is_open)
		open_scan(node, !es->analyze);
	/* Also if the plan has not needed the scan. */
	if (s->query == NULL)
		ask(node, false, true);
	p = reader_plan(s->reader);
	is_exact = s->is_exact && !p->dropped;
	only_counts = s->count == 0 && !s->has_conditions && is_exact;
	ExplainPropertyText("Lamina Path", only_counts ? "metadata_only" : is_exact ? "fast_path" : "generic", es);
	ExplainPropertyInteger("Granules Scanned", NULL, only_counts ? 0 : p->granules_read, es);
	ExplainPropertyInteger("Granules Pruned", NULL, only_counts ? p->granules : p->granules - p->granules_read, es);
	ExplainPropertyInteger("Granules Total", NULL, p->granules, es);
	ExplainPropertyInteger("Parts Scanned", NULL, only_counts ? 0 : p->parts_read, es);
	ExplainPropertyInteger("Parts Pruned", NULL, only_counts ? p->parts : p->parts - p->parts_read, es);
	if (s->projection != NULL)
		ExplainPropertyText("Projection Used", s->projection, es);
}

PG_FUNCTION_INFO_V1(fdw_handler_wrapper);
Datum
fdw_handler_wrapper(PG_FUNCTION_ARGS)
{
	FdwRoutine *r = makeNode(FdwRoutine);

	r->GetForeignRelSize = get_size;
	r->GetForeignPaths = get_paths;
	r->GetForeignPlan = get_plan;
	r->BeginForeignScan = begin_scan;
	r->IterateForeignScan = iterate_scan;
	r->ReScanForeignScan = rescan;
	r->EndForeignScan = end_scan;
	r->ExplainForeignScan = explain_scan;
	PG_RETURN_POINTER(r);
}
