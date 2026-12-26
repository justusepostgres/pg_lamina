/* The two threads of a foreign scan take turns, so nothing here but `stop` is used by both at once: PostgreSQL's thread asks
 * and waits, the reader (src/pg/scan.blood) answers and waits. A batch stays valid until the reader's next turn. */
#include "bridge.h"
#include "reader.h"

#include <pthread.h>
#include <time.h>

#include "miscadmin.h"

struct Reader
{
	pthread_t	thread;
	pthread_mutex_t lock;
	pthread_cond_t turned;
	bool		its_turn;		/* the reader's */

	/* What PostgreSQL's side wants. */
	bool		stop;			/* can be set at any time, also in the middle of the reader's work */
	bool		skip;			/* no more rows of this query */
	char	   *job;
	char	   *query;
	bool		explain;

	/* What the reader's side has. */
	bool		waits_for_query;
	bool		ended;
	uint64		rows;
	bool		is_last;
	char	   *error;
	ReaderPlan	plan;
	int			columns;
	ReaderColumn column[FLEXIBLE_ARRAY_MEMBER];
};

/* ---- The reader's side. It must not call PostgreSQL. ---- */

/* Let the other side go on and wait for the next turn. */
static void
reader_yields(Reader *r)
{
	pthread_mutex_lock(&r->lock);
	r->its_turn = false;
	pthread_cond_broadcast(&r->turned);
	while (!r->its_turn)
		pthread_cond_wait(&r->turned, &r->lock);
	pthread_mutex_unlock(&r->lock);
}

/* Whether the scan is over. The reader asks this from all the threads that work for it. */
int32
lamina_reader_stops(uint64 scan)
{
	return __atomic_load_n(&((Reader *) (uintptr_t) scan)->stop, __ATOMIC_RELAXED);
}

int64
lamina_reader_wait(uint64 scan)
{
	Reader	   *r = (Reader *) (uintptr_t) scan;

	r->rows = 0;
	r->is_last = false;
	if (lamina_reader_stops(scan))
		return -1;
	r->waits_for_query = true;
	reader_yields(r);
	r->waits_for_query = false;
	return lamina_reader_stops(scan) ? -1 : (int64) (strlen(r->query) * 2 + (r->explain ? 1 : 0));
}

void
lamina_reader_query(uint64 scan, uint8_t *out, size_t n)
{
	memcpy(out, ((Reader *) (uintptr_t) scan)->query, n);
}

void
lamina_reader_planned(uint64 scan, uint64 parts, uint64 parts_read, uint64 granules, uint64 granules_read, int32 dropped)
{
	((Reader *) (uintptr_t) scan)->plan = (ReaderPlan) {parts, parts_read, granules, granules_read, dropped != 0};
}

void
lamina_reader_column(uint64 scan, uint64 i, const int64_t *ints, size_t n_ints, const double *floats, size_t n_floats,
					 const uint32_t *offsets, size_t n_offsets, const uint8_t *text, size_t n_text, const uint8_t *nulls, size_t n_nulls)
{
	Reader	   *r = (Reader *) (uintptr_t) scan;

	if (i < (uint64) r->columns)
		r->column[i] = (ReaderColumn) {ints, floats, offsets, text, n_nulls ? nulls : NULL};
}

int32
lamina_reader_rows(uint64 scan, uint64 n, int32 is_last)
{
	Reader	   *r = (Reader *) (uintptr_t) scan;

	r->rows = n;
	r->is_last = is_last != 0;
	reader_yields(r);
	return !lamina_reader_stops(scan) && !r->skip;
}

static void
reader_fails(Reader *r, const char *why, size_t n)
{
	free(r->error);
	r->error = malloc(n + 1);
	if (r->error == NULL)
		return;
	memcpy(r->error, why, n);
	r->error[n] = '\0';
}

void
lamina_reader_failed(uint64 scan, const uint8_t *why, size_t n)
{
	reader_fails((Reader *) (uintptr_t) scan, (const char *) why, n);
}

static void *
reader_runs(void *arg)
{
	Reader	   *r = arg;

	(void) blood_thread_enter();
	lamina_read_table((uint64) (uintptr_t) r, (const uint8_t *) r->job, strlen(r->job));
	if (blood_last_trap_code() != 0)
	{
		char		text[1024];

		snprintf(text, sizeof(text), "pg_lamina internal error: %s", blood_last_trap_msg());
		reader_fails(r, text, strlen(text));
	}
	else if (!lamina_reader_stops((uint64) (uintptr_t) r) && r->error == NULL)
		reader_fails(r, "the reader ended early", 22);
	blood_thread_leave();
	pthread_mutex_lock(&r->lock);
	r->ended = true;
	r->rows = 0;
	r->its_turn = false;
	pthread_cond_broadcast(&r->turned);
	pthread_mutex_unlock(&r->lock);
	return NULL;
}

/* ---- PostgreSQL's side. ---- */

/* Wait until it is this side's turn. */
static void
await_reader(Reader *r, bool may_throw)
{
	pthread_mutex_lock(&r->lock);
	while (r->its_turn)
	{
		struct timespec until;

		clock_gettime(CLOCK_REALTIME, &until);
		until.tv_nsec += 50 * 1000 * 1000;
		if (until.tv_nsec >= 1000 * 1000 * 1000)
		{
			until.tv_sec++;
			until.tv_nsec -= 1000 * 1000 * 1000;
		}
		pthread_cond_timedwait(&r->turned, &r->lock, &until);
		if (may_throw && INTERRUPTS_PENDING_CONDITION())
		{
			pthread_mutex_unlock(&r->lock);
			CHECK_FOR_INTERRUPTS();
			pthread_mutex_lock(&r->lock);
		}
	}
	pthread_mutex_unlock(&r->lock);
}

static void
give_turn(Reader *r)
{
	pthread_mutex_lock(&r->lock);
	r->its_turn = !r->ended;
	pthread_cond_broadcast(&r->turned);
	pthread_mutex_unlock(&r->lock);
}

static void
take_turns(Reader *r)
{
	give_turn(r);
	await_reader(r, true);
	if (r->error != NULL)
	{
		char	   *why = pstrdup(r->error);

		ereport(ERROR, (errcode(ERRCODE_FDW_ERROR), errmsg("lamina_fdw: %s", why)));
	}
}

Reader *
reader_open(const char *job, int columns)
{
	Reader	   *r = calloc(1, offsetof(Reader, column) + sizeof(ReaderColumn) * Max(columns, 1));
	int			failure;

	if (r == NULL || (r->job = strdup(job)) == NULL)
	{
		free(r);
		ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory")));
	}
	r->columns = columns;
	r->its_turn = true;
	pthread_mutex_init(&r->lock, NULL);
	pthread_cond_init(&r->turned, NULL);
	/* Signals are for PostgreSQL's thread. */
	lamina_ignore_signals();
	failure = pthread_create(&r->thread, NULL, reader_runs, r);
	lamina_hear_signals();
	if (failure != 0)
	{
		free(r->job);
		free(r);
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_RESOURCES), errmsg("could not start a thread: %s", strerror(failure))));
	}
	return r;
}

void
reader_ask(Reader *r, const char *query, bool explain)
{
	char	   *copy = strdup(query);

	if (copy == NULL)
		ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory")));
	await_reader(r, true);
	r->skip = true;
	while (!r->waits_for_query && !r->ended)
		take_turns(r);
	r->skip = false;
	free(r->query);
	r->query = copy;
	r->explain = explain;
	take_turns(r);
}

uint64
reader_batch(const Reader *r, const ReaderColumn **columns)
{
	*columns = r->column;
	return r->rows;
}

bool
reader_is_last(const Reader *r)
{
	return r->is_last;
}

void
reader_advance(Reader *r)
{
	if (r->rows != 0)
		take_turns(r);
}

const ReaderPlan *
reader_plan(const Reader *r)
{
	return &r->plan;
}

void
reader_close(Reader *r)
{
	/* First of all, so that the reader does not finish what nobody wants. It still uses all this until it has ended. */
	__atomic_store_n(&r->stop, true, __ATOMIC_RELAXED);
	await_reader(r, false);
	give_turn(r);
	pthread_join(r->thread, NULL);
	pthread_mutex_destroy(&r->lock);
	pthread_cond_destroy(&r->turned);
	free(r->job);
	free(r->query);
	free(r->error);
	free(r);
}
