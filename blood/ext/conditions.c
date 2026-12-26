/* Only operators and functions of pg_catalog are understood, and only on values that both sides compare alike. */
#include "bridge.h"
#include "conditions.h"

#include <math.h>

#include "access/htup_details.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "executor/nodeSubplan.h"
#include "nodes/primnodes.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/datetime.h"
#include "utils/lsyscache.h"
#include "utils/numeric.h"
#include "utils/pg_locale.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"

/* How much of a condition the text says. */
typedef enum
{
	NOTHING, PART, ALL
}			Said;

typedef struct
{
	Oid			type;
	Datum		value;
	bool		is_null;
}			Constant;

void
put_quoted(StringInfo out, const char *name)
{
	appendStringInfoChar(out, '"');
	for (; *name; name++)
	{
		if (*name == '"')
			appendStringInfoChar(out, '"');
		appendStringInfoChar(out, *name);
	}
	appendStringInfoChar(out, '"');
}

static void
put_text_literal(StringInfo out, const char *s)
{
	appendStringInfoChar(out, '\'');
	for (; *s; s++)
	{
		if (*s == '\'')
			appendStringInfoChar(out, '\'');
		appendStringInfoChar(out, *s);
	}
	appendStringInfoChar(out, '\'');
}

/* Look through casts that change nothing, but character(n) and other text compare differently. */
static Node *
plain(Node *e)
{
	while (e != NULL && IsA(e, RelabelType))
	{
		RelabelType *r = (RelabelType *) e;

		if ((r->resulttype == BPCHAROID) != (exprType((Node *) r->arg) == BPCHAROID))
			break;
		e = (Node *) r->arg;
	}
	return e;
}

/* The column that an expression is, or NULL. */
static Form_pg_attribute
column_of(Node *e, const ConditionContext *cx)
{
	Var		   *v = (Var *) plain(e);

	if (v == NULL || !IsA(v, Var) || v->varlevelsup != 0 || v->varno != cx->relid || v->varattno <= 0)
		return NULL;
	return TupleDescAttr(cx->columns, v->varattno - 1);
}

static bool
constant_of(Node *e, const ConditionContext *cx, Constant *out)
{
	e = plain(e);
	if (e == NULL)
		return false;
	if (IsA(e, Const))
	{
		Const	   *c = (Const *) e;

		*out = (Constant) {c->consttype, c->constvalue, c->constisnull};
		return true;
	}
	if (IsA(e, Param))
	{
		Param	   *p = (Param *) e;

		if (p->paramkind == PARAM_EXTERN && cx->params != NULL && p->paramid >= 1 && p->paramid <= cx->params->numParams)
		{
			ParamExternData space;
			ParamExternData *v = &cx->params->params[p->paramid - 1];

			if (cx->params->paramFetch != NULL)
				v = cx->params->paramFetch(cx->params, p->paramid, cx->speculative, &space);
			if (v == NULL || !OidIsValid(v->ptype))
				return false;
			*out = (Constant) {v->ptype, v->value, v->isnull};
			return true;
		}
		if (p->paramkind == PARAM_EXEC && cx->execution != NULL && p->paramid >= 0 && p->paramid < cx->computed)
		{
			ParamExecData *v = &cx->execution->ecxt_param_exec_vals[p->paramid];

			/* The result of a subquery that has not run yet. */
			if (v->execPlan != NULL)
				ExecSetParamPlan(v->execPlan, cx->execution);
			*out = (Constant) {p->paramtype, v->value, v->isnull};
			return true;
		}
	}
	return false;
}

static bool
is_text(Oid type)
{
	return type == TEXTOID || type == VARCHAROID || type == BPCHAROID;
}

static bool
put_time(StringInfo out, Oid type, Datum d)
{
	int			year;
	int			month;
	int			day;

	if (type == DATEOID)
	{
		DateADT		date = DatumGetDateADT(d);

		if (DATE_NOT_FINITE(date))
			return false;
		j2date(date + POSTGRES_EPOCH_JDATE, &year, &month, &day);
		if (year < 1 || year > 9999)
			return false;
		appendStringInfo(out, "DATE '%04d-%02d-%02d'", year, month, day);
	}
	else
	{
		Timestamp	t = DatumGetTimestamp(d);
		struct pg_tm tm;
		fsec_t		us;

		if (TIMESTAMP_NOT_FINITE(t) || timestamp2tm(t, NULL, &tm, &us, NULL, NULL) != 0 || tm.tm_year < 1 || tm.tm_year > 9999)
			return false;
		appendStringInfo(out, "TIMESTAMP '%04d-%02d-%02d %02d:%02d:%02d.%06d'", tm.tm_year, tm.tm_mon, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, (int) us);
	}
	return true;
}

/* Append a constant that a column of type `column` is compared with. */
static bool
put_value(StringInfo out, Oid column, Oid type, Datum d)
{
	switch (column)
	{
		case BOOLOID:
			if (type != BOOLOID)
				return false;
			appendStringInfoString(out, DatumGetBool(d) ? "TRUE" : "FALSE");
			return true;
		case INT2OID:
		case INT4OID:
		case INT8OID:
			{
				int64		v;

				if (type == INT2OID)
					v = DatumGetInt16(d);
				else if (type == INT4OID)
					v = DatumGetInt32(d);
				else if (type == INT8OID)
					v = DatumGetInt64(d);
				else
					return false;
				if (v == PG_INT64_MIN)
					return false;
				appendStringInfo(out, INT64_FORMAT, v);
				return true;
			}
		case FLOAT8OID:
			{
				double		v;

				if (type == FLOAT8OID)
					v = DatumGetFloat8(d);
				else if (type == FLOAT4OID)
					v = DatumGetFloat4(d);
				else if (type == INT2OID)
					v = DatumGetInt16(d);
				else if (type == INT4OID)
					v = DatumGetInt32(d);
				else if (type == INT8OID)
					v = (double) DatumGetInt64(d);
				else
					return false;
				if (isnan(v))
					appendStringInfoString(out, "CAST('NaN' AS double precision)");
				else if (isinf(v))
					appendStringInfoString(out, v > 0 ? "CAST('Infinity' AS double precision)" : "CAST('-Infinity' AS double precision)");
				else
					appendStringInfo(out, "CAST('%.17g' AS double precision)", v);
				return true;
			}
		case DATEOID:
		case TIMESTAMPOID:
			return type == column && put_time(out, type, d);
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
			if (!is_text(type) || (type == BPCHAROID) != (column == BPCHAROID))
				return false;
			put_text_literal(out, TextDatumGetCString(d));
			return true;
		default:
			return false;
	}
}

/* Whether equal text has the same bytes. */
static bool
is_exact(Oid collation)
{
	return OidIsValid(collation) && get_collation_isdeterministic(collation);
}

/* Whether text is ordered by its bytes. */
static bool
is_bytewise(Oid collation)
{
	if (!OidIsValid(collation))
		return false;
	if (collation == C_COLLATION_OID)
		return true;
#if PG_VERSION_NUM >= 180000
	return pg_newlocale_from_collation(collation)->collate_is_c;
#else
	return lc_collate_is_c(collation);
#endif
}

/* The name of an operator of PostgreSQL itself. */
static bool
operator_name(Oid op, NameData *out)
{
	HeapTuple	t = SearchSysCache1(OPEROID, ObjectIdGetDatum(op));
	bool		is_ours = false;

	if (!HeapTupleIsValid(t))
		return false;
	if (((Form_pg_operator) GETSTRUCT(t))->oprnamespace == PG_CATALOG_NAMESPACE)
	{
		*out = ((Form_pg_operator) GETSTRUCT(t))->oprname;
		is_ours = true;
	}
	ReleaseSysCache(t);
	return is_ours;
}

static bool
is_function(Oid function, const char *name)
{
	return get_func_namespace(function) == PG_CATALOG_NAMESPACE && strcmp(get_func_name(function), name) == 0;
}

/* The operator with its sides exchanged, or NULL if it is no comparison. */
static const char *
mirrored(const char *op)
{
	static const char *const pairs[][2] = {{"=", "="}, {"<>", "<>"}, {"<", ">"}, {"<=", ">="}, {">", "<"}, {">=", "<="}};

	for (int i = 0; i < lengthof(pairs); i++)
		if (strcmp(op, pairs[i][0]) == 0)
			return pairs[i][1];
	return NULL;
}

static Said
put_like(StringInfo out, OpExpr *op, bool negated, const ConditionContext *cx)
{
	Form_pg_attribute c = column_of(linitial(op->args), cx);
	Constant	v;
	char	   *pattern;
	int			slashes = 0;

	if (c == NULL || !(c->atttypid == TEXTOID || c->atttypid == VARCHAROID) || !is_exact(op->inputcollid))
		return NOTHING;
	if (!constant_of(lsecond(op->args), cx, &v) || v.is_null || !is_text(v.type))
		return NOTHING;
	pattern = TextDatumGetCString(v.value);
	/* PostgreSQL has an error for this one. */
	for (char *s = pattern + strlen(pattern); s > pattern && s[-1] == '\\'; s--)
		slashes++;
	if (slashes % 2 != 0)
		return NOTHING;
	put_quoted(out, NameStr(c->attname));
	appendStringInfoString(out, negated ? " NOT LIKE " : " LIKE ");
	put_text_literal(out, pattern);
	if (strchr(pattern, '\\') != NULL)
		appendStringInfoString(out, " ESCAPE '\\'");
	return ALL;
}

/* `date_trunc('month', column)` and `extract(year FROM column)`, which tables are often partitioned by. Returns the type
 * to compare with, or InvalidOid. */
static Oid
put_function(StringInfo out, Node *e, const ConditionContext *cx)
{
	static const char *const units[] = {"year", "quarter", "month", "week", "day", "hour", "minute"};
	FuncExpr   *f = (FuncExpr *) plain(e);
	FuncExpr   *inner;
	Form_pg_attribute c;
	Constant	unit;
	char	   *word;
	bool		truncates;

	if (f == NULL || !IsA(f, FuncExpr) || list_length(f->args) != 2)
		return InvalidOid;
	truncates = f->funcresulttype == TIMESTAMPOID && is_function(f->funcid, "date_trunc");
	if (!truncates && !is_function(f->funcid, "extract") && !is_function(f->funcid, "date_part"))
		return InvalidOid;
	if (!constant_of(linitial(f->args), cx, &unit) || unit.is_null || !is_text(unit.type))
		return InvalidOid;
	word = TextDatumGetCString(unit.value);
	c = column_of(lsecond(f->args), cx);
	inner = (FuncExpr *) plain(lsecond(f->args));
	if (c == NULL && inner != NULL && IsA(inner, FuncExpr) && list_length(inner->args) == 1 && inner->funcresulttype == TIMESTAMPOID && is_function(inner->funcid, "timestamp"))
	{
		c = column_of(linitial(inner->args), cx);
		if (c != NULL && c->atttypid != DATEOID)
			return InvalidOid;
	}
	if (c == NULL || (c->atttypid != DATEOID && c->atttypid != TIMESTAMPOID))
		return InvalidOid;
	if (!truncates)
	{
		if (pg_strcasecmp(word, "year") != 0)
			return InvalidOid;
		appendStringInfoString(out, "EXTRACT(year FROM ");
		put_quoted(out, NameStr(c->attname));
		appendStringInfoChar(out, ')');
		return f->funcresulttype;
	}
	for (int i = 0; i < lengthof(units); i++)
		if (pg_strcasecmp(word, units[i]) == 0)
		{
			bool		is_date = c->atttypid == DATEOID;

			appendStringInfo(out, "date_trunc('%s', %s", units[i], is_date ? "CAST(" : "");
			put_quoted(out, NameStr(c->attname));
			appendStringInfoString(out, is_date ? " AS timestamp))" : ")");
			return TIMESTAMPOID;
		}
	return InvalidOid;
}

/* A year as a number, which PostgreSQL has as numeric or double precision. */
static bool
put_year(StringInfo out, const Constant *v)
{
	char	   *s;

	if (v->type == FLOAT8OID)
		s = psprintf("%.17g", DatumGetFloat8(v->value));
	else if (v->type == NUMERICOID)
		s = DatumGetCString(DirectFunctionCall1(numeric_out, v->value));
	else
		return false;
	if (strlen(s) > 15 || strspn(s, "0123456789.") != strlen(s))
		return false;
	appendStringInfoString(out, s);
	return true;
}

static Said
put_comparison(StringInfo out, OpExpr *op, const char *name, const ConditionContext *cx)
{
	const char *flipped = mirrored(name);

	if (flipped == NULL)
		return NOTHING;
	for (int side = 0; side < 2; side++)
	{
		Node	   *l = list_nth(op->args, side);
		Node	   *r = list_nth(op->args, 1 - side);
		const char *as = side == 0 ? name : flipped;
		Form_pg_attribute c = column_of(l, cx);
		Constant	v;
		int			start = out->len;

		if (c != NULL)
		{
			bool		orders = strcmp(name, "=") != 0 && strcmp(name, "<>") != 0;

			if (is_text(c->atttypid) && !(orders ? is_bytewise(op->inputcollid) : is_exact(op->inputcollid)))
				return NOTHING;
			if (!constant_of(r, cx, &v) || v.is_null)
				return NOTHING;
			put_quoted(out, NameStr(c->attname));
			appendStringInfo(out, " %s ", as);
			return put_value(out, c->atttypid, v.type, v.value) ? ALL : NOTHING;
		}
		{
			Oid			type = put_function(out, l, cx);

			if (OidIsValid(type) && constant_of(r, cx, &v) && !v.is_null)
			{
				appendStringInfo(out, " %s ", as);
				if (type != TIMESTAMPOID ? put_year(out, &v) : (v.type == TIMESTAMPOID || v.type == DATEOID) && put_time(out, v.type, v.value))
					return ALL;
			}
		}
		out->len = start;
	}
	return NOTHING;
}

/* `column = ANY (list)` and `column <> ALL (list)`. */
static Said
put_list(StringInfo out, ScalarArrayOpExpr *op, const ConditionContext *cx)
{
	NameData	name;
	Form_pg_attribute c;
	Node	   *list;
	Constant	array;
	int			count = 0;

	if (list_length(op->args) != 2 || !operator_name(op->opno, &name) || strcmp(NameStr(name), op->useOr ? "=" : "<>") != 0)
		return NOTHING;
	c = column_of(linitial(op->args), cx);
	if (c == NULL || (is_text(c->atttypid) && !is_exact(op->inputcollid)))
		return NOTHING;
	put_quoted(out, NameStr(c->attname));
	appendStringInfoString(out, op->useOr ? " IN (" : " NOT IN (");
	list = plain(lsecond(op->args));
	if (constant_of(list, cx, &array))
	{
		Oid			element = get_element_type(array.type);
		int16		len;
		bool		by_value;
		char		align;
		Datum	   *values;
		bool	   *nulls;

		if (array.is_null || !OidIsValid(element))
			return NOTHING;
		get_typlenbyvalalign(element, &len, &by_value, &align);
		deconstruct_array(DatumGetArrayTypeP(array.value), element, len, by_value, align, &values, &nulls, &count);
		for (int i = 0; i < count; i++)
		{
			if (i > 0)
				appendStringInfoString(out, ", ");
			if (nulls[i])
				appendStringInfoString(out, "NULL");
			else if (!put_value(out, c->atttypid, element, values[i]))
				return NOTHING;
		}
	}
	else if (list != NULL && IsA(list, ArrayExpr) && !((ArrayExpr *) list)->multidims)
	{
		ListCell   *cell;

		foreach(cell, ((ArrayExpr *) list)->elements)
		{
			Constant	v;

			if (!constant_of(lfirst(cell), cx, &v))
				return NOTHING;
			if (count++ > 0)
				appendStringInfoString(out, ", ");
			if (v.is_null)
				appendStringInfoString(out, "NULL");
			else if (!put_value(out, c->atttypid, v.type, v.value))
				return NOTHING;
		}
	}
	/* An empty list has no SQL text. */
	if (count == 0)
		return NOTHING;
	appendStringInfoChar(out, ')');
	return ALL;
}

static Said
put_boolean_test(StringInfo out, BooleanTest *t, const ConditionContext *cx)
{
	/* Like the tests, none of these is ever NULL. */
	static const char *const forms[] = {
		[IS_TRUE] = "(%s IS NOT NULL AND %s = TRUE)", [IS_NOT_TRUE] = "(%s IS NULL OR %s = FALSE)",
		[IS_FALSE] = "(%s IS NOT NULL AND %s = FALSE)", [IS_NOT_FALSE] = "(%s IS NULL OR %s = TRUE)",
		[IS_UNKNOWN] = "(%s IS NULL)", [IS_NOT_UNKNOWN] = "(%s IS NOT NULL)"
	};
	Form_pg_attribute c = column_of((Node *) t->arg, cx);
	StringInfoData name;
	const char *s;

	if (c == NULL || c->atttypid != BOOLOID)
		return NOTHING;
	initStringInfo(&name);
	put_quoted(&name, NameStr(c->attname));
	for (s = forms[t->booltesttype]; *s; s++)
		if (*s == '%')
		{
			appendStringInfoString(out, name.data);
			s++;
		}
		else
			appendStringInfoChar(out, *s);
	return ALL;
}

static Said put_condition(StringInfo out, Node *e, const ConditionContext *cx);

/* Conditions joined by AND, of which some may stay unsaid, or by OR, of which none may. */
static Said
put_joined(StringInfo out, List *list, bool is_or, const ConditionContext *cx)
{
	int			start = out->len;
	int			count = 0;
	Said		all = ALL;
	ListCell   *cell;

	appendStringInfoChar(out, '(');
	foreach(cell, list)
	{
		int			before = out->len;
		Said		one;

		if (count > 0)
			appendStringInfoString(out, is_or ? " OR " : " AND ");
		one = put_condition(out, lfirst(cell), cx);
		if (one != ALL)
			all = PART;
		if (one != NOTHING)
			count++;
		else if (is_or)
			return NOTHING;
		else
			out->len = before;
	}
	appendStringInfoChar(out, ')');
	out->data[out->len] = '\0';
	if (count > 0)
		return all;
	out->len = start;
	out->data[start] = '\0';
	return NOTHING;
}

/* Append a condition. If that says nothing, what it appended is for the caller to remove. */
static Said
put_condition(StringInfo out, Node *e, const ConditionContext *cx)
{
	check_stack_depth();
	e = plain(e);
	if (e == NULL)
		return NOTHING;
	switch (nodeTag(e))
	{
		case T_Var:
			{
				Form_pg_attribute c = column_of(e, cx);

				if (c == NULL || c->atttypid != BOOLOID)
					return NOTHING;
				put_quoted(out, NameStr(c->attname));
				appendStringInfoString(out, " = TRUE");
				return ALL;
			}
		case T_NullTest:
			{
				Form_pg_attribute c = column_of((Node *) ((NullTest *) e)->arg, cx);

				if (c == NULL)
					return NOTHING;
				put_quoted(out, NameStr(c->attname));
				appendStringInfoString(out, ((NullTest *) e)->nulltesttype == IS_NULL ? " IS NULL" : " IS NOT NULL");
				return ALL;
			}
		case T_BooleanTest:
			return put_boolean_test(out, (BooleanTest *) e, cx);
		case T_BoolExpr:
			{
				BoolExpr   *b = (BoolExpr *) e;

				if (b->boolop != NOT_EXPR)
					return put_joined(out, b->args, b->boolop == OR_EXPR, cx);
				appendStringInfoString(out, "(NOT ");
				if (put_condition(out, linitial(b->args), cx) != ALL)
					return NOTHING;
				appendStringInfoChar(out, ')');
				return ALL;
			}
		case T_OpExpr:
			{
				OpExpr	   *op = (OpExpr *) e;
				NameData	name;

				if (list_length(op->args) != 2 || !operator_name(op->opno, &name))
					return NOTHING;
				if (strcmp(NameStr(name), "~~") == 0 || strcmp(NameStr(name), "!~~") == 0)
					return put_like(out, op, NameStr(name)[0] == '!', cx);
				return put_comparison(out, op, NameStr(name), cx);
			}
		case T_ScalarArrayOpExpr:
			return put_list(out, (ScalarArrayOpExpr *) e, cx);
		default:
			return NOTHING;
	}
}

bool
put_conditions(StringInfo out, List *conditions, const ConditionContext *cx)
{
	return conditions == NIL || put_joined(out, conditions, false, cx) == ALL;
}
