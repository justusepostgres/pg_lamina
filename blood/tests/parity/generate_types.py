"""Random expressions of every type, nested in subqueries, unions, groups, joins and windows: what types do on their way.
usage: generate_types.py SEED COUNT"""
import random, sys

random.seed(int(sys.argv[1]))
R, C, I = random.random, random.choice, random.randint
COLUMNS = {"int": ["id", "small", "num"], "float": ["ratio", "price"], "text": ["kind", "code", "note"], "date": ["day"], "ts": ["at"], "bool": []}
LITERALS = {
    "int": ["0", "1", "-3", "7", "100", "2147483647", "NULL::int"], "float": ["0.0", "1.5", "-2.25", "1e10", "0.1::real", "NULL::float8"],
    "text": ["'a'", "''", "'x  '", "'12'", "'żółw'", "'2024-01-05'", "NULL::text", "'ab '::char(4)", "'true'"],
    "date": ["'2024-02-29'::date", "date '1969-12-31'", "NULL::date"], "ts": ["'2024-02-29 12:30:00'::timestamp", "timestamp '1970-01-01'"], "bool": ["true", "false", "NULL::bool"]}
CASTS = {"int": ["int", "bigint", "smallint"], "float": ["float8", "real", "numeric"], "text": ["text", "varchar(3)", "char(4)", "varchar", "char(1)", "bpchar"],
         "date": ["date"], "ts": ["timestamp"], "bool": ["bool"]}
# What casts to what. Not timestamps to text: Rust writes them with a T.
FROM = {"int": ["int", "float", "bool"], "float": ["int", "float"], "text": ["int", "float", "text", "date", "bool"], "date": ["date", "ts"], "ts": ["date", "ts"], "bool": ["bool", "int"]}

def expr(t, d, cols):
    """An expression of type `t`, at most `d` deep, over `cols`."""
    if d <= 0 or R() < .2: return C(cols[t]) if cols.get(t) and R() < .8 else C(LITERALS[t])
    e = lambda u=t: expr(u, d - 1, cols)
    k = R()
    if k < .3:
        return C(["({})::{}", "CAST({} AS {})"]).format(e(C(FROM[t])), C(CASTS[t]))
    if k < .42: return f"CASE WHEN {e('bool')} THEN {e()} " + (f"WHEN {e('bool')} THEN {e()} " if R() < .3 else "") + (f"ELSE {e()} " if R() < .8 else "") + "END"
    if k < .5: return f"coalesce({e()}, {e()})"
    if k < .56: return f"nullif({e()}, {e()})"
    if k < .6 and t != "bool": return f"{C(['greatest', 'least'])}(coalesce({e()}, {LITERALS[t][0]}), coalesce({e()}, {LITERALS[t][0]}))"  # NULLs differ on purpose
    if t == "int": return C([lambda: f"({e()} + {I(1, 9)})", lambda: f"({e()} * {I(2, 5)})", lambda: f"({e()} % {I(2, 9)})", lambda: f"-({e()})", lambda: f"length({e('text')})", lambda: f"abs({e()})",
                             lambda: f"extract({C(['year', 'month', 'day'])} FROM {e(C(['date', 'ts']))})::int"])()
    if t == "float": return C([lambda: f"({e()} + {e('int')})", lambda: f"({e()} * 0.5)", lambda: f"-({e()})", lambda: f"round({e()})", lambda: f"floor({e()})", lambda: f"abs({e()})", lambda: f"({e('int')} / 4.0)"])()
    if t == "text": return C([lambda: f"({e()} || {e()})", lambda: f"upper({e()})", lambda: f"lower({e()})", lambda: f"substring({e()}, {I(1, 3)}, {I(1, 4)})", lambda: f"trim({e()})", lambda: f"replace({e()}, 'a', 'bb')",
                              lambda: f"concat({e()}, {e(C(['int', 'text', 'date']))})", lambda: f"left({e()}, {I(0, 3)})", lambda: f"reverse({e()})"])()
    if t == "date": return f"date_trunc('{C(['month', 'year', 'week'])}', {e()})::date"
    if t == "ts": return C([lambda: f"date_trunc('{C(['hour', 'day', 'month'])}', {e()})", lambda: f"({e()} + interval '{I(1, 40)} {C(['day', 'hour', 'month'])}')"])()
    u = C(["int", "float", "text", "date", "ts"])
    return C([lambda: f"({e(u)} {C(['=', '<', '>=', '<>'])} {e(u)})", lambda: f"({e(u)} IS {C(['', 'NOT '])}NULL)", lambda: f"(NOT {e()})", lambda: f"({e()} {C(['AND', 'OR'])} {e()})",
              lambda: f"({e('text')} LIKE '{C(['a%', '%b%', '_x%', '%  '])}')", lambda: f"({e(u)} IN ({C(LITERALS[u])}, {C(LITERALS[u])}))", lambda: f"({e(u)} BETWEEN {e(u)} AND {e(u)})"])()

TYPES = ["int", "float", "text", "text", "date", "ts", "bool"]

def inner(names, types):
    """A subquery whose columns have these names and types, and one row per row of the table."""
    items = ", ".join(f"{expr(t, 2, COLUMNS)} AS {n}" for n, t in zip(names, types))
    return f"SELECT id AS k, {items} FROM events WHERE id < {I(5, 40)}"

def query():
    n = I(1, 3)
    types, names = [C(TYPES) for _ in range(n)], ["x", "y", "z"][:n]
    source = inner(names, types)
    if R() < .3: source += " UNION ALL " + inner(names, types)
    cols = {}
    for a, t in zip(names, types): cols.setdefault(t, []).append(a)
    cols.setdefault("int", []).append("k")
    shape = R()
    where = f" WHERE {expr('bool', 2, cols)}" if R() < .4 else ""
    outs = [(f"o{i}", expr(C(types), 2, cols)) for i in range(I(1, 3))]
    items = ", ".join(f"{e} AS {o}" for o, e in outs)
    if shape < .4: return f"SELECT k, {items} FROM ({source}) s{where} ORDER BY k, {', '.join(o for o, _ in outs)}"
    if shape < .65:
        a = ", ".join(f"{C(['min', 'max', 'count', 'count'])}({e}) AS a{i}" for i, e in enumerate(expr(C(types), 1, cols) for _ in range(2)))
        return f"SELECT {outs[0][1]} AS g, {a}, count(*) AS n FROM ({source}) s{where} GROUP BY 1 ORDER BY 1, 4, 2, 3"
    # Rust takes a number behind an alias in ORDER BY for a position.
    if shape < .75 and not any(not set(e) - set("-()0123456789") for _, e in outs): return f"SELECT DISTINCT {items} FROM ({source}) s{where} ORDER BY {', '.join(o for o, _ in outs)}"
    if shape < .85: return f"WITH c AS ({source}) SELECT a.k, a.x, b.x AS bx FROM c a JOIN c b ON a.x = b.x ORDER BY a.k, b.k, a.x LIMIT 50"
    if shape < .95: return f"SELECT k, {C(['first_value', 'lag', 'max', 'min'])}({outs[0][1]}) OVER (ORDER BY k, x) AS w FROM ({source}) s{where} ORDER BY k, w"
    if R() < .5: return f"SELECT count(*) AS n FROM events WHERE {expr('bool', 3, COLUMNS)}"
    return f"SELECT count(*) AS n FROM events WHERE code IN (SELECT x::text FROM ({source}) s)"

for _ in range(int(sys.argv[2])): print(query())
