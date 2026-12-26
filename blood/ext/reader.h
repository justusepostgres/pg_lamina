/* A thread that reads a table's rows for one foreign scan. */
#ifndef PG_LAMINA_READER_H
#define PG_LAMINA_READER_H

#include "postgres.h"

/* A column of the batch at hand. Numbers, dates and booleans are in `ints`; `nulls` is NULL if there are none. */
typedef struct
{
	const int64 *ints;
	const double *floats;
	const uint32 *offsets;
	const uint8 *text;
	const uint8 *nulls;
}			ReaderColumn;

/* What the last query reads. `dropped` is set if some conditions could not be used. */
typedef struct
{
	uint64		parts;
	uint64		parts_read;
	uint64		granules;
	uint64		granules_read;
	bool		dropped;
}			ReaderPlan;

typedef struct Reader Reader;

extern Reader *reader_open(const char *job, int columns);

/* Ask for the rows of a query, or with `explain` only for its plan. Afterwards the first batch is at hand. Rows of an
 * earlier query that are left are dropped. */
extern void reader_ask(Reader *r, const char *query, bool explain);

/* The rows of the batch at hand, 0 at the end. */
extern uint64 reader_batch(const Reader *r, const ReaderColumn **columns);

/* Whether no rows follow the batch at hand. */
extern bool reader_is_last(const Reader *r);

/* Go to the next batch. */
extern void reader_advance(Reader *r);

extern const ReaderPlan *reader_plan(const Reader *r);

/* End the thread. Does not throw. */
extern void reader_close(Reader *r);

#endif
