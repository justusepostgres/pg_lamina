/* SQL for the Blood side: statements in, rows as text out; and heap rows by column. */
#include "bridge.h"

#include <pthread.h>
#include <signal.h>

#include "access/htup_details.h"
#include "access/xact.h"
#include "catalog/pg_class.h"
#include "catalog/pg_type.h"
#include "commands/trigger.h"
#include "access/detoast.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "varatt.h"

static ErrorData *first_error = NULL;
static char *own_error = NULL;
static StringInfoData answer;
static StringInfoData result;
static Reading reading;
static Identity ourselves;

/* Everything here lives until the outermost call into Blood ends. */
static MemoryContext bridge_context = NULL;
static int	calls = 0;

void
lamina_call_begins(CallState *outer)
{
	MemoryContext old;

	if (bridge_context == NULL)
		bridge_context = AllocSetContextCreate(TopMemoryContext, "pg_lamina bridge", ALLOCSET_DEFAULT_SIZES);
	if (calls == 0)
		MemoryContextReset(bridge_context);
	*outer = (CallState) {first_error, own_error, answer, result, reading, ourselves};
	old = MemoryContextSwitchTo(bridge_context);
	initStringInfo(&answer);
	initStringInfo(&result);
	MemoryContextSwitchTo(old);
	first_error = NULL;
	own_error = NULL;
	reading = (Reading) {0};
	calls++;
	lamina_ignore_signals();
}

ErrorData *
lamina_call_ends(const CallState *outer, StringInfo gave)
{
	ErrorData  *e = first_error;
	char	   *own = own_error;
	StringInfoData mine = result;

	/* First what must happen in any case, because what follows can run out of memory. */
	pfree(answer.data);
	first_error = outer->first_error;
	own_error = outer->own_error;
	answer = outer->answer;
	result = outer->result;
	reading = outer->reading;
	ourselves = outer->ourselves;
	calls--;
	lamina_hear_signals();

	if (e == NULL && (own != NULL || blood_last_trap_code() != 0))
	{
		MemoryContext old = MemoryContextSwitchTo(bridge_context);

		e = palloc0(sizeof(ErrorData));
		e->elevel = ERROR;
		e->sqlerrcode = own && strncmp(own, "permission denied", 17) == 0 ? ERRCODE_INSUFFICIENT_PRIVILEGE :
			own && strncmp(own, "could not serialize access", 26) == 0 ? ERRCODE_T_R_SERIALIZATION_FAILURE : ERRCODE_INTERNAL_ERROR;
		e->message = own ? own : pstrdup("pg_lamina internal error");
		if (own == NULL)
			e->detail = pstrdup(blood_last_trap_msg());
		e->assoc_context = bridge_context;
		MemoryContextSwitchTo(old);
	}
	if (e == NULL && gave != NULL)
	{
		initStringInfo(gave);
		appendBinaryStringInfo(gave, mine.data, mine.len);
	}
	pfree(mine.data);
	return e;
}

void
lamina_throw(ErrorData *e)
{
	/* PostgreSQL has not seen our own errors yet; its errors know where they came from. */
	if (e->filename == NULL)
		ThrowErrorData(e);
	ReThrowError(e);
}

static sigset_t heard;
static int	ignoring = 0;
static pthread_t backend_thread;

void
lamina_ignore_signals(void)
{
	sigset_t	all;

	if (ignoring++ > 0)
		return;
	backend_thread = pthread_self();
	sigfillset(&all);
	pthread_sigmask(SIG_SETMASK, &all, &heard);
}

void
lamina_hear_signals(void)
{
	if (--ignoring == 0)
		pthread_sigmask(SIG_SETMASK, &heard, NULL);
}

bool
lamina_has_error(void)
{
	return first_error != NULL;
}

/* Called inside PG_CATCH. */
void
lamina_keep_error(void)
{
	MemoryContext old = MemoryContextSwitchTo(bridge_context);

	first_error = CopyErrorData();
	FlushErrorState();
	MemoryContextSwitchTo(old);
}

int64
lamina_answer(const char *data, size_t len)
{
	resetStringInfo(&answer);
	enlargeStringInfo(&answer, (int) Min(len, (size_t) MaxAllocSize));
	appendBinaryStringInfo(&answer, data, (int) len);
	return answer.len;
}

int64
lamina_answer_len(void)
{
	return answer.len;
}

/* The answer of the last call, `n` bytes long as that call said. */
void
lamina_take(uint8_t *out, size_t n)
{
	memcpy(out, answer.data, Min(n, (size_t) answer.len));
}

/* What the function returns to its caller in SQL. */
int32
lamina_give(const uint8_t *data, size_t n)
{
	GUARD(-1, {
		enlargeStringInfo(&result, (int) Min(n, (size_t) MaxAllocSize));
		appendBinaryStringInfo(&result, (const char *) data, (int) n);
	});
	return 0;
}

void
lamina_fail(const uint8_t *text, size_t n)
{
	own_error = MemoryContextAlloc(bridge_context, n + 1);
	memcpy(own_error, text, n);
	own_error[n] = '\0';
}

/* The message of the error that was kept, which is forgotten. */
int64
lamina_forgive(void)
{
	ErrorData  *e = first_error;

	if (e == NULL)
		return 0;
	first_error = NULL;
	return lamina_answer(e->message ? e->message : "", e->message ? strlen(e->message) : 0);
}

int32
lamina_say(int32 level, const uint8_t *text, size_t n)
{
	GUARD(-1, {
		char	   *s = pnstrdup((const char *) text, n);

		ereport(level == 0 ? DEBUG1 : level == 1 ? NOTICE : level == 3 ? LOG : WARNING, (errmsg("%s", s)));
		pfree(s);
	});
	return 0;
}

/* Whether the statement was cancelled or this backend has to end. Any thread may ask, but only the backend's own
 * receives signals. */
int32
lamina_is_cancelled(void)
{
	if (ignoring > 0 && pthread_equal(pthread_self(), backend_thread))
	{
		lamina_hear_signals();
		lamina_ignore_signals();
	}
	return QueryCancelPending || ProcDiePending;
}

int32
lamina_check_interrupts(void)
{
	GUARD(-1, CHECK_FOR_INTERRUPTS());
	return 0;
}

/* A length (-1 for NULL) and the bytes. */
void
put_cell(StringInfo out, const char *data, int len)
{
	int32		n = data == NULL ? -1 : len;

	appendBinaryStringInfo(out, (char *) &n, 4);
	if (n > 0)
		appendBinaryStringInfo(out, data, n);
}

/* Parameters as cells; all are text, so statements cast them. */
static int
read_cells(const uint8_t *args, size_t n, Oid *types, Datum *values, char *nulls)
{
	size_t		at = 0;
	int			count = 0;

	while (at + 4 <= n && count < FUNC_MAX_ARGS)
	{
		int32		len;

		memcpy(&len, args + at, 4);
		at += 4;
		types[count] = TEXTOID;
		nulls[count] = len < 0 ? 'n' : ' ';
		values[count] = len < 0 ? (Datum) 0 : PointerGetDatum(cstring_to_text_with_len((const char *) args + at, len));
		at += len < 0 ? 0 : len;
		count++;
	}
	return count;
}

static void
run_sql(const char *sql, size_t sql_len, const uint8_t *args, size_t args_len, bool look)
{
	Oid			types[FUNC_MAX_ARGS];
	Datum		values[FUNC_MAX_ARGS];
	char		nulls[FUNC_MAX_ARGS];
	int			count = read_cells(args, args_len, types, values, nulls);
	char	   *text = pnstrdup(sql, sql_len);
	int			rc;

	PushActiveSnapshot(GetLatestSnapshot());
	rc = SPI_execute_with_args(text, count, types, values, nulls, look, 0);
	if (rc < 0)
		elog(ERROR, "SPI_execute failed: %s", SPI_result_code_string(rc));
	resetStringInfo(&answer);
	{
		uint64		affected = SPI_processed;
		int32		cols = SPI_tuptable ? SPI_tuptable->tupdesc->natts : 0;
		int32		rows = SPI_tuptable ? (int32) SPI_tuptable->numvals : 0;

		appendBinaryStringInfo(&answer, (char *) &affected, 8);
		appendBinaryStringInfo(&answer, (char *) &cols, 4);
		appendBinaryStringInfo(&answer, (char *) &rows, 4);
		for (int32 r = 0; r < rows; r++)
			for (int32 c = 1; c <= cols; c++)
			{
				char	   *v = SPI_getvalue(SPI_tuptable->vals[r], SPI_tuptable->tupdesc, c);

				put_cell(&answer, v, v ? (int) strlen(v) : 0);
				if (v)
					pfree(v);
			}
		if (SPI_tuptable)
			SPI_freetuptable(SPI_tuptable);
	}
	PopActiveSnapshot();
}

/* Run a statement. Returns the length of the answer: rows affected (u64), columns and rows (i32), then the cells. */
int64
lamina_sql(const uint8_t *sql, size_t sql_len, const uint8_t *args, size_t args_len)
{
	GUARD(-1, run_sql((const char *) sql, sql_len, args, args_len, false));
	return answer.len;
}

/* As `lamina_sql`, for a query that sees what is committed now, also if the transaction has an older snapshot. */
int64
lamina_look(const uint8_t *sql, size_t sql_len, const uint8_t *args, size_t args_len)
{
	GUARD(-1, run_sql((const char *) sql, sql_len, args, args_len, true));
	return answer.len;
}

/* Become the owner of a relation for statements that can run code of that owner: defaults, triggers and, since the
 * planner computes them, expressions of indexes. Like PostgreSQL's own maintenance, without the settings of the session
 * and unable to leave anything behind for later. An error ends this too. */
int32
lamina_become_owner(uint32 relation)
{
	GUARD(-1, {
		HeapTuple	t = SearchSysCache1(RELOID, ObjectIdGetDatum(relation));
		Oid			owner;

		if (!HeapTupleIsValid(t))
			elog(ERROR, "cache lookup failed for relation %u", relation);
		owner = ((Form_pg_class) GETSTRUCT(t))->relowner;
		ReleaseSysCache(t);
		GetUserIdAndSecContext(&ourselves.user, &ourselves.context);
		/* The owner's rights must not hide rows from us. */
		SetUserIdAndSecContext(owner, ourselves.context | SECURITY_RESTRICTED_OPERATION | SECURITY_NOFORCE_RLS);
		ourselves.settings = NewGUCNestLevel();
		RestrictSearchPath();
	});
	return 0;
}

int32
lamina_become_ourselves(void)
{
	GUARD(-1, {
		AtEOXact_GUC(false, ourselves.settings);
		SetUserIdAndSecContext(ourselves.user, ourselves.context);
	});
	return 0;
}

/* Begin to read the rows of a query, which `lamina_read` then hands out. */
int32
lamina_open(const uint8_t *sql, size_t n)
{
	GUARD(-1, {
		char	   *text = pnstrdup((const char *) sql, n);

		PushActiveSnapshot(GetLatestSnapshot());
		reading = (Reading) {0};
		reading.portal = SPI_cursor_open_with_args(NULL, text, 0, NULL, NULL, NULL, false, 0);
		PopActiveSnapshot();
		if (reading.portal == NULL)
			elog(ERROR, "cannot open a cursor: %s", SPI_result_code_string(SPI_result));
	});
	return 0;
}

int32
lamina_close(void)
{
	GUARD(-1, {
		if (reading.fetched)
			SPI_freetuptable(reading.fetched);
		if (reading.portal)
			SPI_cursor_close(reading.portal);
		reading = (Reading) {0};
	});
	return 0;
}

/* Bytes of a value that has a fixed size in a part, 0 for text. */
static int
width_of(Oid type)
{
	switch (type)
	{
		case BOOLOID: return 1;
		case INT2OID: return 2;
		case INT4OID: case DATEOID: return 4;
		case INT8OID: case FLOAT8OID: case TIMESTAMPOID: return 8;
		case TEXTOID: case VARCHAROID: case BPCHAROID: return 0;
		default:
			ereport(ERROR, (errmsg("unsupported PostgreSQL type OID %u; supported: boolean, smallint, integer, bigint, date, timestamp, double precision, text, varchar, char", type)));
	}
	return 0;
}

#define DAYS_TO_UNIX 10957
#define MICROS_TO_UNIX INT64CONST(946684800000000)

/* PostgreSQL counts dates and timestamps from 2000, parts from 1970. */
static void
put_fixed(char *to, Oid type, Datum d)
{
	switch (type)
	{
		case BOOLOID:
			*to = DatumGetBool(d) ? 1 : 0;
			break;
		case INT2OID:
		{
			int16		v = DatumGetInt16(d);

			memcpy(to, &v, 2);
			break;
		}
		case INT4OID:
		{
			int32		v = DatumGetInt32(d);

			memcpy(to, &v, 4);
			break;
		}
		case DATEOID:
		{
			int32		v = DatumGetDateADT(d);

			if (DATE_NOT_FINITE(v))
				ereport(ERROR, (errmsg("infinite dates are unsupported")));
			if (v > PG_INT32_MAX - DAYS_TO_UNIX)
				ereport(ERROR, (errmsg("date exceeds Arrow range")));
			v += DAYS_TO_UNIX;
			memcpy(to, &v, 4);
			break;
		}
		case TIMESTAMPOID:
		{
			int64		v = DatumGetTimestamp(d);

			if (TIMESTAMP_NOT_FINITE(v))
				ereport(ERROR, (errmsg("infinite timestamps are unsupported")));
			if (v > PG_INT64_MAX - MICROS_TO_UNIX)
				ereport(ERROR, (errmsg("timestamp exceeds Arrow range")));
			v += MICROS_TO_UNIX;
			memcpy(to, &v, 8);
			break;
		}
		case FLOAT8OID:
		{
			float8		v = DatumGetFloat8(d);

			memcpy(to, &v, 8);
			break;
		}
		default:
		{
			int64		v = DatumGetInt64(d);

			memcpy(to, &v, 8);
		}
	}
}

/* Rows fetched at a time. */
#define FETCH_ROWS 1024
/* Text that an answer may have, unless a single row has more. An answer can't have more than 1 GB. */
#define MOST_TEXT (64 * 1024 * 1024)

/* Whether there is another row, which is then `reading.next` of the fetched ones. */
static bool
fetch_row(void)
{
	if (reading.next < reading.count)
		return true;
	if (reading.fetched)
		SPI_freetuptable(reading.fetched);
	reading.fetched = NULL;
	SPI_cursor_fetch(reading.portal, true, FETCH_ROWS);
	reading.fetched = SPI_tuptable;
	reading.count = SPI_processed;
	reading.next = 0;
	return reading.count > 0;
}

/* Walk each tuple once and collect its values by column. */
static int64
read_rows(int32 most)
{
	TupleDesc	desc;
	int			cols;
	uint64		rows = 0;
	Size		text = 0;
	Datum	   *values;
	bool	   *nulls;
	StringInfoData *data;
	StringInfoData *missing;
	StringInfoData *ends;
	int		   *width;

	resetStringInfo(&answer);
	if (!fetch_row())
		return 0;
	desc = reading.fetched->tupdesc;
	cols = desc->natts;
	values = palloc(sizeof(Datum) * cols);
	nulls = palloc(sizeof(bool) * cols);
	data = palloc(sizeof(StringInfoData) * cols);
	missing = palloc(sizeof(StringInfoData) * cols);
	ends = palloc(sizeof(StringInfoData) * cols);
	width = palloc(sizeof(int) * cols);
	for (int c = 0; c < cols; c++)
	{
		width[c] = width_of(TupleDescAttr(desc, c)->atttypid);
		initStringInfo(&data[c]);
		initStringInfo(&missing[c]);
		initStringInfo(&ends[c]);
	}
	do
	{
		Size		more = 0;

		if (rows == 0 || reading.next == 0)
		{
			/* Every fetch has a descriptor of its own. Make room for all that has a fixed size. */
			int			n = (int) (reading.count - reading.next);

			desc = reading.fetched->tupdesc;
			for (int c = 0; c < cols; c++)
			{
				enlargeStringInfo(&missing[c], n);
				enlargeStringInfo(width[c] ? &data[c] : &ends[c], n * (width[c] ? width[c] : 4));
			}
		}
		heap_deform_tuple(reading.fetched->vals[reading.next], desc, values, nulls);
		/* Without values that are stored elsewhere a row is small. */
		if (HeapTupleHasExternal(reading.fetched->vals[reading.next]))
			for (int c = 0; c < cols; c++)
				if (width[c] == 0 && !nulls[c])
					more += toast_raw_datum_size(values[c]) - VARHDRSZ;
		if (rows > 0 && text + more > MOST_TEXT)
			break;
		for (int c = 0; c < cols; c++)
		{
			missing[c].data[missing[c].len++] = nulls[c] ? 1 : 0;
			if (width[c])
			{
				char		v[8] = {0};

				if (!nulls[c])
					put_fixed(v, TupleDescAttr(desc, c)->atttypid, values[c]);
				appendBinaryStringInfoNT(&data[c], v, width[c]);
			}
			else
			{
				uint32		end;

				if (!nulls[c])
				{
					struct varlena *raw = (struct varlena *) DatumGetPointer(values[c]);
					struct varlena *v = pg_detoast_datum_packed(raw);

					appendBinaryStringInfoNT(&data[c], VARDATA_ANY(v), VARSIZE_ANY_EXHDR(v));
					text += VARSIZE_ANY_EXHDR(v);
					if (v != raw)
						pfree(v);
				}
				end = (uint32) data[c].len;
				appendBinaryStringInfoNT(&ends[c], (char *) &end, 4);
			}
		}
		rows++;
		reading.next++;
	} while (rows < most && fetch_row());
	appendBinaryStringInfo(&answer, (char *) &rows, 8);
	for (int c = 0; c < cols; c++)
	{
		appendBinaryStringInfoNT(&answer, missing[c].data, missing[c].len);
		appendBinaryStringInfoNT(&answer, ends[c].data, ends[c].len);
		appendBinaryStringInfoNT(&answer, data[c].data, data[c].len);
		pfree(missing[c].data);
		pfree(ends[c].data);
		pfree(data[c].data);
	}
	return answer.len;
}

/* The next rows of the open query, at most `most`; 0 when there are none. The answer has the number of rows (u64), then for each
 * column a byte per row that is 1 for NULL, for text the end of each value (u32), and the values. */
int64
lamina_read(int32 most)
{
	int64		n = 0;

	GUARD(-1, n = read_rows(most));
	return n;
}

/* The transition tables of the trigger that is running become visible to SQL. */
static TriggerData *running_trigger = NULL;

void
lamina_set_trigger(TriggerData *t)
{
	running_trigger = t;
}

int32
lamina_show_transition_tables(void)
{
	GUARD(-1, {
		if (running_trigger == NULL || SPI_register_trigger_data(running_trigger) != SPI_OK_TD_REGISTER)
			elog(ERROR, "cannot read the changed rows of the trigger");
	});
	return 0;
}

/* Subtransactions, for statements that may fail without failing everything. */
#define MOST_NESTED 8
static struct
{
	MemoryContext context;
	ResourceOwner owner;
}			nested[MOST_NESTED];
static int	depth = 0;

int32
lamina_begin(void)
{
	GUARD(-1, {
		if (depth == MOST_NESTED)
			elog(ERROR, "too many nested subtransactions");
		nested[depth].context = CurrentMemoryContext;
		nested[depth].owner = CurrentResourceOwner;
		depth++;
		BeginInternalSubTransaction(NULL);
		MemoryContextSwitchTo(nested[depth - 1].context);
	});
	return 0;
}

/* End it: keep what it did, or undo it along with the error that was kept. */
int32
lamina_end(int32 keep)
{
	if (!keep)
		first_error = NULL;
	GUARD(-1, {
		depth--;
		if (keep)
			ReleaseCurrentSubTransaction();
		else
			RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(nested[depth].context);
		CurrentResourceOwner = nested[depth].owner;
	});
	return 0;
}

void
lamina_forget_subtransactions(void)
{
	depth = 0;
}
