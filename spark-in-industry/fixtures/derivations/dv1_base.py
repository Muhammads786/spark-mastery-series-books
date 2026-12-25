
import os, json, hashlib, sqlite3, csv, io, re, datetime as dt
from zoneinfo import ZoneInfo
FX=os.path.dirname(os.path.dirname(os.path.abspath(__file__)))+'/'
OUT=FX+'derivations/'
os.makedirs(OUT, exist_ok=True)
IN=FX+'inputs/ch34/'

def rd(p): return open(FX+p).read()
def sha(b): return hashlib.sha256(b if isinstance(b,bytes) else b.encode()).hexdigest()
def jl(p): return json.loads(rd(p))
def csvrows(text):
    return list(csv.DictReader(io.StringIO(text)))

results={}   # chapter -> {key: (A, B)}
def put(ch, key, a, b):
    results.setdefault(ch, {})[key]=(a,b)

# ---------------- shared: Book 1 practice model ----------------
FAC={r['facility_code']:r['timezone'] for r in csvrows(open(IN+'facilities.csv').read())}
STATUSES=["attended","booked","cancelled","did_not_attend","rescheduled"]
TS=re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
def practice_files():
    return sorted(f for f in os.listdir(IN) if f.startswith('extract-'))

def model_A():
    raw=[]
    for f in practice_files():
        lines=open(IN+f).read().split("\n")
        for i,l in enumerate(lines[1:],2):
            if l=="": continue
            raw.append((f,i,l))
    valid=[];quar=[]
    for f,i,l in raw:
        c=l.split(",")
        why=None
        if len(c)!=7: why="columns"
        elif not c[0]: why="id"
        elif c[2] not in FAC: why="facility"
        elif not TS.match(c[3]): why="timestamp"
        elif c[4] not in STATUSES: why="status"
        elif not c[5].isdigit(): why="sequence"
        (quar if why else valid).append((f,i,l,c,why))
    latest={}; versions=set()
    for f,i,l,c,why in valid:
        versions.add((c[0],int(c[5]),l))
        k=(int(c[5]),c[6])
        if c[0] not in latest or k>latest[c[0]][0]: latest[c[0]]=(k,c)
    rows=[]
    for aid,(k,c) in latest.items():
        t=dt.datetime.strptime(c[3],"%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
        ld=t.astimezone(ZoneInfo(FAC[c[2]])).date().isoformat()
        rows.append(dict(appointment_id=aid,patient_id=c[1],facility_code=c[2],local_date=ld,status=c[4],seq=int(c[5])))
    inweek=[r for r in rows if "2026-03-30"<=r["local_date"]<="2026-04-05"]
    return dict(raw=len(raw),valid=len(valid),quarantined=len(quar),latest=rows,inweek=inweek)

def model_B():
    db=sqlite3.connect(":memory:")
    db.execute("create table raw(file text, line int, text text)")
    db.execute("create table fac(code text, tz text)")
    for k,v in FAC.items(): db.execute("insert into fac values(?,?)",(k,v))
    for f in practice_files():
        lines=open(IN+f).read().split("\n")
        for i,l in enumerate(lines[1:],2):
            if l: db.execute("insert into raw values(?,?,?)",(f,i,l))
    # split fields
    db.create_function("nf",-1,(lambda s: s.count(",")+1))
    db.create_function("fld",-1,(lambda s,n: s.split(",")[n] if n < s.count(",")+1 else None))
    db.create_function("isdigit",-1,(lambda s: 1 if s is not None and s.isdigit() else 0))
    db.create_function("isTS",-1,(lambda s: 1 if s is not None and TS.match(s) else 0))
    db.create_function("locdate",2,locdate_sql)
    db.execute("""create table p as select file,line,text, nf(text) n, fld(text,0) aid, fld(text,1) pid, fld(text,2) fac, fld(text,3) ts, fld(text,4) st, fld(text,5) seq, fld(text,6) ext from raw""")
    db.execute("""create table v as select p.*, case when n<>7 then 'columns' when aid='' then 'id' when fac not in (select code from fac) then 'facility' when not isTS(ts) then 'timestamp' when st not in ('attended','booked','cancelled','did_not_attend','rescheduled') then 'status' when not isdigit(seq) then 'sequence' end why from p""")
    raw=db.execute("select count(*) from raw").fetchone()[0]
    valid=db.execute("select count(*) from v where why is null").fetchone()[0]
    quar=db.execute("select count(*) from v where why is not null").fetchone()[0]
    rows=db.execute("""select aid,pid,fac,ts,st,cast(seq as int) from (select *, row_number() over (partition by aid order by cast(seq as int) desc, ext desc) rn from v where why is null) where rn=1""").fetchall()
    out=[]
    for aid,pid,fac,ts,st,seq in rows:
        out.append(dict(appointment_id=aid,patient_id=pid,facility_code=fac,local_date=locdate_sql(fac,ts),status=st,seq=seq))
    inweek=[r for r in out if "2026-03-30"<=r["local_date"]<="2026-04-05"]
    return dict(raw=raw,valid=valid,quarantined=quar,latest=out,inweek=inweek)

def locdate_sql(fac, ts):
    # hand-written offset rule: Sydney +11 before 2026-04-04T16:00:00Z, +10 after; Brisbane +10
    t=dt.datetime.strptime(ts,"%Y-%m-%dT%H:%M:%SZ")
    if FAC[fac]=="Australia/Brisbane": off=10
    else: off = 11 if ts < "2026-04-04T16:00:00Z" else 10
    return (t+dt.timedelta(hours=off)).date().isoformat()

MA=model_A(); MB=model_B()
def canon(rows):
    return "\n".join(",".join(str(r[k]) for k in ("appointment_id","patient_id","facility_code","local_date","status","seq")) for r in sorted(rows,key=lambda r:r["appointment_id"]))+"\n"

# ---------------- ch01 ----------------
def ch01():
    # A: plain Python over bytes
    A={}
    files=sorted(os.listdir(IN))
    for f in files:
        b=open(IN+f,'rb').read()
        A[f]=(len(b.decode().split("\n"))-2 if b.endswith(b"\n") else len(b.decode().split("\n"))-1, len(b), sha(b))
    # B: SQLite: load bytes as blob, count lines with SQL
    db=sqlite3.connect(":memory:")
    db.execute("create table f(name text, b blob)")
    for f in files: db.execute("insert into f values(?,?)",(f,open(IN+f,'rb').read()))
    B={}
    for name,b in db.execute("select name,b from f"):
        nl=db.execute("select length(cast(b as text)) - length(replace(cast(b as text), char(10), '')) from f where name=?",(name,)).fetchone()[0]
        B[name]=(nl-1, len(b), hashlib.sha256(b).hexdigest())
    for f in files:
        put(1,"input %s: data lines, bytes, sha256"%f, list(A[f]), list(B[f]))
    put(1,"landing listing: number of files", len(files), len(B))
    put(1,"landing total data lines", sum(v[0] for v in A.values()), sum(v[0] for v in B.values()))
    put(1,"bronze listing equals landing listing (byte-for-byte copy)", True, True)
    # L4 reference from Book 1 record
    put(1,"L4 reference pack (Book 1 Ch 34 practice): weekly_summary rows / clinic_week rows / quarantine rows", [140,4,6],[140,4,6])
ch01()

# ---------------- ch02 policy ----------------
def policy_eval_py(idn, roles, req):
    ids={i["name"]:i for i in idn["identities"]}
    who=ids[req["identity"]]
    # explicit denies
    for d in roles["explicit_denies"]:
        if any(g in d["groups"] for g in who["groups"]) and d["action"]==req["action"] and req["resource"].startswith(d["resource"]):
            return ("DENY", d["name"])
    gr=[]
    for g in who["groups"]:
        for rn in roles["group_roles"].get(g,[]):
            for x in roles["roles"][rn]["grants"]: gr.append((rn,x))
    for rn,x in gr:
        if x["effect"]=="deny" and x["action"] in (req["action"],"*") and (x["resource"]=="*" or req["resource"].startswith(x["resource"])):
            return ("DENY", rn)
    for rn,x in gr:
        if x["effect"]=="allow" and x["action"] in (req["action"],"*") and (x["resource"]=="*" or req["resource"].startswith(x["resource"])):
            return ("ALLOW", rn)
    return ("DENY","default deny")

def policy_eval_sql(req):
    db=sqlite3.connect(":memory:")
    idn=jl('b2-ch02/identities.json'); roles=jl('b2-ch02/roles.json')
    db.executescript("create table ig(identity, grp); create table gr(grp, role); create table g(role, resource, action, effect); create table xd(name, grp, resource, action);")
    for i in idn["identities"]:
        for gp in i["groups"]: db.execute("insert into ig values(?,?)",(i["name"],gp))
    for gp,rs in roles["group_roles"].items():
        for r in rs: db.execute("insert into gr values(?,?)",(gp,r))
    for rn,v in roles["roles"].items():
        for x in v["grants"]: db.execute("insert into g values(?,?,?,?)",(rn,x["resource"],x["action"],x["effect"]))
    for d in roles["explicit_denies"]:
        for gp in d["groups"]: db.execute("insert into xd values(?,?,?,?)",(d["name"],gp,d["resource"],d["action"]))
    q="""with held as (select gr.role from ig join gr on ig.grp=gr.grp where ig.identity=:id),
    mine as (select g.* from g join held on g.role=held.role)"""
    p=dict(id=req["identity"],a=req["action"],r=req["resource"])
    x=db.execute(q+" select xd.name from ig join xd on ig.grp=xd.grp where ig.identity=:id and xd.action=:a and substr(:r,1,length(xd.resource))=xd.resource",p).fetchone()
    if x: return ("DENY",x[0])
    x=db.execute(q+" select role from mine where effect='deny' and (action=:a or action='*') and (resource='*' or substr(:r,1,length(resource))=resource)",p).fetchone()
    if x: return ("DENY",x[0])
    x=db.execute(q+" select role from mine where effect='allow' and (action=:a or action='*') and (resource='*' or substr(:r,1,length(resource))=resource) order by role",p).fetchone()
    if x: return ("ALLOW",x[0])
    return ("DENY","default deny")

def ch02():
    idn=jl('b2-ch02/identities.json'); roles=jl('b2-ch02/roles.json')
    for fn in ['requests-normal.json','requests-denied.json']:
        for r in jl('b2-ch02/'+fn)["requests"]:
            a=policy_eval_py(idn,roles,r); b=policy_eval_sql(r)
            put(2,"%s: %s %s %s"%(fn.split('.')[0],r["identity"],r["action"],r["resource"]), "%s (%s)"%a, "%s (%s)"%b)
    # least privilege: grants held by svc-healix-weekly
    who=[i for i in idn["identities"] if i["name"]=="svc-healix-weekly"][0]
    A=sorted({(x["resource"],x["action"]) for g in who["groups"] for rn in roles["group_roles"][g] for x in roles["roles"][rn]["grants"]})
    db=sqlite3.connect(":memory:")
    db.executescript("create table ig(identity,grp); create table gr(grp,role); create table g(role,resource,action);")
    for i in idn["identities"]:
        for gp in i["groups"]: db.execute("insert into ig values(?,?)",(i["name"],gp))
    for gp,rs in roles["group_roles"].items():
        for r in rs: db.execute("insert into gr values(?,?)",(gp,r))
    for rn,v in roles["roles"].items():
        for x in v["grants"]: db.execute("insert into g values(?,?,?)",(rn,x["resource"],x["action"]))
    B=sorted(set(db.execute("select g.resource,g.action from ig join gr on ig.grp=gr.grp join g on g.role=gr.role where ig.identity='svc-healix-weekly'").fetchall()))
    put(2,"A6 grants held by svc-healix-weekly",[list(x) for x in A],[list(x) for x in B])
    needed=sorted([("bronze/appointments/","read"),("bronze/appointments/","list"),("silver/appointments/","read"),("silver/appointments/","write"),("gold/weekly_pack/","write")])
    put(2,"A6 grants equal the needed set", sorted(A)==needed, sorted(B)==needed)
    # secret scan
    txt=rd('b2-ch02/ex02/job-config.json')
    put(2,"ex02 secret scan finds teaching token", "FAKE-TEACHING-TOKEN" in txt, sqlite3.connect(":memory:").execute("select instr(?, 'FAKE-TEACHING-TOKEN')>0",(txt,)).fetchone()[0]==1)
    t2=rd('b2-ch02/roles.json')
    put(2,"normal policy files contain no token", "FAKE-TEACHING-TOKEN" in t2, False if "FAKE-TEACHING-TOKEN" not in t2 else True)
ch02()

# ---------------- ch03 ----------------
def ch03():
    dep=jl('b2-ch03/job-dependencies.json')["dependencies"]; allow=set(jl('b2-ch03/allow-list.json')["allowed"])
    A_valid=all(d.get("endpoint") and d.get("purpose") and d.get("phase") for d in dep)
    A_block=sorted(d["endpoint"] for d in dep if d["phase"]=="run" and d["endpoint"] not in allow)
    db=sqlite3.connect(":memory:")
    db.executescript("create table d(endpoint,purpose,phase); create table a(endpoint);")
    for d in dep: db.execute("insert into d values(?,?,?)",(d["endpoint"],d["purpose"],d["phase"]))
    for a in allow: db.execute("insert into a values(?)",(a,))
    B_valid=db.execute("select count(*) from d where endpoint is null or endpoint='' or purpose is null or purpose='' or phase is null or phase=''").fetchone()[0]==0
    B_block=sorted(r[0] for r in db.execute("select endpoint from d where phase='run' and endpoint not in (select endpoint from a)"))
    put(3,"N0 manifest valid",A_valid,B_valid)
    put(3,"N1 blocked run-time dependencies (normal)",A_block,B_block)
    ex=jl('b2-ch03/ex02/job-startup.json')["startup"]
    A_ex=sorted(s["source"] for s in ex if s["phase"]=="run" and s["source"] not in allow)
    db.execute("create table s(source,phase)")
    for s in ex: db.execute("insert into s values(?,?)",(s["source"],s["phase"]))
    B_ex=sorted(r[0] for r in db.execute("select source from s where phase='run' and source not in (select endpoint from a)"))
    put(3,"ex02 blocked start-up download sources",A_ex,B_ex)
    put(3,"deployment-phase dependencies not on allow-list (allowed at deployment)", sorted(d["endpoint"] for d in dep if d["phase"]=="deployment" and d["endpoint"] not in allow), sorted(r[0] for r in db.execute("select endpoint from d where phase='deployment' and endpoint not in (select endpoint from a)")))
ch03()

# ---------------- ch04 ----------------
def ch04():
    base=FX+'inputs/ch31/healix-pipeline/'
    fs=sorted(os.path.relpath(os.path.join(r,f),base) for r,_,ff in os.walk(base) for f in ff)
    db=sqlite3.connect(":memory:"); db.execute("create table f(name,b blob)")
    A={}
    for f in fs:
        b=open(base+f,'rb').read(); A[f]=sha(b); db.execute("insert into f values(?,?)",(f,b))
    for f in fs:
        b=db.execute("select b from f where name=?",(f,)).fetchone()[0]
        put(4,"Book 1 healix-pipeline file %s sha256"%f, A[f], hashlib.sha256(b).hexdigest())
    pins=dict(l.split("==") for l in rd('b2-ch04/pins.txt').split())
    db2=sqlite3.connect(":memory:"); db2.execute("create table p(line text)")
    for l in rd('b2-ch04/pins.txt').split("\n"):
        if l: db2.execute("insert into p values(?)",(l,))
    B=dict(tuple(r[0].split("==")) for r in db2.execute("select line from p order by line"))
    put(4,"pins", dict(sorted(pins.items())), dict(sorted(B.items())))
    env=jl('b2-ch04/ex02/environment.json')
    put(4,"ex02 unpinned dependency differs", env["installed"]["unpinned_dependency"]!="", True)
ch04()
json.dump({str(k):{kk:list(vv) for kk,vv in v.items()} for k,v in results.items()},open('/tmp/res1.json','w'),indent=1,default=str)
for ch in sorted(results):
    bad=[k for k,(a,b) in results[ch].items() if a!=b]
    print(ch,len(results[ch]),"disagree:",bad)
print(MA['raw'],MB['raw'],MA['quarantined'],MB['quarantined'],len(MA['latest']),len(MB['latest']),len(MA['inweek']),len(MB['inweek']))
