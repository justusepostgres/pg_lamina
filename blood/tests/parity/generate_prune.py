import random
random.seed(5)
W=["","żółw","alpha","a much longer value that repeats now and then","日本語テキスト","x","alphabet","unique-5","zz","a much longer val"]
q=lambda s:"'"+s.replace("'","''")+"'"
P=["https://example.com/%d/page/%d"%(a,b) for a,b in((0,0),(3,2513),(9,4999),(7,37),(5,1),(11,3))]+["https://example.com/3/page/2513?q=12395827033722513","http","zzz",""]
def val(c):
    r=random.random
    return {"small":lambda:str(random.randint(-27,27)),"id":lambda:str(random.randint(-1,1000)),"t":lambda:q(random.choice(W)),"path":lambda:q(random.choice(P)),
     "f64":lambda:random.choice(["0","-9000","7213","24000.5","-577.25","100000"]),"d":lambda:q(random.choice(["1945-05-12","1954-11-10","2003-10-21","2054-11-15","2060-01-01"])),
     "ts_us":lambda:q(random.choice(["2049-12-03 00:21:27","1969-12-20","2380-01-01"])),"i64":lambda:str(random.randint(-2**62,2**62))}[c]()
C=["small","t","path","f64","d","id","ts_us","i64"]
def leaf(lead):
    c=random.choice(lead if random.random()<.6 else C); k=random.random()
    if k<.45: return f"{c} {random.choice(['=','=','=','<','<=','>','>=','<>'])} {val(c)}"
    if k<.6: return f"{c} {random.choice(['','NOT '])}IN ({', '.join(val(c) for _ in range(random.randint(1,4)))})"
    if k<.7: return f"{c} {random.choice(['','NOT '])}BETWEEN {val(c)} AND {val(c)}"
    if k<.78: return f"{random.choice([c,'none','b'])} IS {random.choice(['','NOT '])}NULL"
    if k<.84: return random.choice(["b","NOT b","b IS TRUE","b = false"])
    c,p=random.choice([("t",["alpha%","%longer value%","unique-1%","al_ha%","%","","żó%"]),("path",["https://example.com/3/page/25%","%/page/4999?q=1%","%/3/page/2513?q=12395827033722513","http%_5?q=%","%nowhere%","https://example.com/9%"])])
    return f"{c} {random.choice(['','','NOT '])}{random.choice(['LIKE','LIKE','ILIKE'])} {q(random.choice(p))}"
def cond(lead):
    n=random.choice([1,2,2,3]); x=[leaf(lead) for _ in range(n)]
    s=x[0]
    for y in x[1:]:
        s=f"{s} AND {y}" if random.random()<.75 else f"({s} OR {y})"
    return f"NOT ({s})" if random.random()<.12 else s
for i in range(120):
    t,lead=random.choice([("s1",["small","t"]),("s2",["path","f64"]),("s3",C),("s4",["d","small"])])
    print(f"SELECT count(*), sum(id), min(path), max(t) FROM {t} WHERE {cond(lead)}")
# Conditions on the period a time falls in.
def period():
    c=random.choice(["d","ts_us"]); v=val(c); op=random.choice(["=","=","<","<=",">",">=","<>"]); year=random.choice([1945,1954,1969,1970,2003,2049,2054,2055,2380])
    u=random.choice(["year","quarter","month","week","day","hour","minute"])
    if random.random()<.5 and c=="d": v=q(f"{year}-{random.choice(['01-01','04-01','11-01','05-17'])}")
    k=random.random()
    if k<.6: s=f"date_trunc('{u}', {c}) {op} {'timestamp ' if random.random()<.5 else ''}{v}"
    elif k<.85: s=f"extract(year FROM {c}) {op} {year}"
    else: s=f"{c}::date {op} {'date ' if ' ' not in v else ''}{v}"
    return f"NOT ({s})" if random.random()<.15 else s
for i in range(80):
    t=random.choice(["s1","s3","s4"])
    print(f"SELECT count(*), sum(id), min(path), max(t) FROM {t} WHERE {period()}"+(f" AND {period()}" if random.random()<.3 else ""))
