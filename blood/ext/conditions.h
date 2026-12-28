/* PostgreSQL's conditions on one table as SQL text for the Blood side. */
#ifndef PG_LAMINA_CONDITIONS_H
#define PG_LAMINA_CONDITIONS_H

#include "postgres.h"
#include "access/tupdesc.h"
#include "nodes/execnodes.h"
#include "nodes/pg_list.h"

typedef struct
{
	Index		relid;			/* the table in the plan's range table */
	TupleDesc	columns;
	ParamListInfo params;		/* parameters of the statement, or NULL */
	ExprContext *execution;		/* where to find values that the plan computes, or NULL if it does not run yet */
	int			computed;		/* how many of those there are */
	bool		speculative;	/* only for EXPLAIN */
}			ConditionContext;

/* Append what is known to hold for every row that passes `conditions`, joined by AND. Rows may pass this text and fail
 * the conditions, never the other way round. Returns whether both mean the same. */
extern bool put_conditions(StringInfo out, List *conditions, const ConditionContext *cx);

/* Append a name in double quotes. */
extern void put_quoted(StringInfo out, const char *name);

#endif
