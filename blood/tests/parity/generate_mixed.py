"""Random queries that combine aggregates, keys, filters and orders, which hand-written ones seldom do.
usage: generate_mixed.py SEED COUNT TABLE:INTS:FLOATS:TEXTS:TIMES..."""
import random, sys

random.seed(int(sys.argv[1]))
R, C = random.random, random.choice
tables = []
for a in sys.argv[3:]:
    name, *lists = a.split(":")
    tables.append((name, [[c for c in l.split(",") if c] for l in lists]))

def number(t):
    c = C(t[1][0])
    return C([c, c, c, f"{c} + {random.randint(-3, 9)}", f"{c} * 2", f"abs({c})", f"{c} % 7"])

def aggregate(t):
    ints, floats, texts, times = t[1]
    k = R()
    if k < .1: return "count(*)"
    if k < .25: return f"count({C(ints + floats + texts + times)})"
    if k < .5: return f"sum({number(t)})"
    if k < .62: return f"avg({number(t)})"
    if k < .8: return f"{C(['min', 'max'])}({C(ints + floats + texts + times)})"
    if k < .88: return f"count(DISTINCT {C(ints + texts)})"
    if k < .94: return f"sum({C(ints)}) FILTER (WHERE {condition(t)})"
    return f"{C(['stddev', 'variance'])}({C(ints)})"

def condition(t):
    ints, floats, texts, times = t[1]
    k = R()
    if k < .35: return f"{C(ints)} {C(['=', '<>', '<', '>', '<=', '>='])} {random.randint(-20, 200)}"
    if k < .5: return f"{C(ints + texts + times)} IS {C(['', 'NOT '])}NULL"
    if k < .65: return f"{C(texts)} {C(['>', '<', '<>'])} '{C('abkmxz')}'"
    if k < .75: return f"{C(ints)} IN ({random.randint(-9, 20)}, {random.randint(0, 99)}, {random.randint(0, 9)})"
    if k < .85: return f"{C(texts)} LIKE '{C(['%a%', 'a%', '%e', '_b%'])}'"
    return f"({condition(t)} {C(['AND', 'OR'])} {condition(t)})"

def key(t):
    ints, floats, texts, times = t[1]
    k = R()
    if k < .35: return C(texts)
    if k < .6: return C(ints) + " % 5"
    if k < .7: return f"({condition(t)})"
    if k < .8: return f"{C(['length', 'octet_length'])}({C(texts)})"
    if k < .9 and times: return f"date_trunc('month', {C(times)})"
    return f"CASE WHEN {condition(t)} THEN {C(ints)} % 3 ELSE 1 END"

for _ in range(int(sys.argv[2])):
    t = C(tables)
    keys = [key(t) for _ in range(C([0, 1, 1, 1, 2, 2, 3]))]
    aggs = [aggregate(t) for _ in range(random.randint(1, 5))]
    # The same column in several aggregates is where shared inputs go wrong.
    if R() < .5:
        c = C(t[1][0])
        aggs += random.sample([f"count({c})", f"sum({c})", f"avg({c})", f"min({c})", f"max({c})", f"count(DISTINCT {c})", f"sum({c} + 1)", f"sum(abs({c}))"], random.randint(2, 4))
    q = "SELECT " + ", ".join(f"{x} AS c{i}" for i, x in enumerate(keys + aggs)) + " FROM " + t[0]
    if R() < .5: q += " WHERE " + condition(t)
    if keys: q += " GROUP BY " + ", ".join(str(i + 1) for i in range(len(keys)))
    if keys and R() < .25: q += f" HAVING count(*) > {C([1, 5, 50])}"
    q += " ORDER BY " + ", ".join(f"{i + 1}{C(['', ' DESC'])} NULLS LAST" for i in range(len(keys) + len(aggs)))
    print(q + " LIMIT 50")
