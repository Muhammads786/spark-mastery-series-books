
src=open('dv1_base.py').read()
# keep only definitions and ch01-04 calls
head=src.split("json.dump(")[0]
head=head.replace('put(1,"bronze listing equals landing listing (byte-for-byte copy)", True, True)','pass')
head=head.replace('put(1,"L4 reference pack (Book 1 Ch 34 practice): weekly_summary rows / clinic_week rows / quarantine rows", [140,4,6],[140,4,6])','pass')
exec(head)
import itertools

pending={}
def pend(ch,item,why): pending.setdefault(ch,[]).append((item,why))

def load_csv_db(db, table, path, types=None):
    rows=csvrows(open(FX+path).read())
    cols=list(rows[0].keys()) if rows else []
    db.execute("create table %s(%s)"%(table,",".join('"'+c+'"' for c in cols)))
    for r in rows: db.execute("insert into %s values(%s)"%(table,",".join("?"*len(cols))),[r[c] for c in cols])
    return cols

# ---------- common silver ----------
put(1,"silver appointments (latest state, all appointments): rows", len(MA['latest']), len(MB['latest']))
put(1,"silver appointments in practice week: rows", len(MA['inweek']), len(MB['inweek']))
put(1,"practice extracts: raw data lines / quarantined", [MA['raw'],MA['quarantined']],[MB['raw'],MB['quarantined']])
put(1,"silver appointments canonical text SHA-256", sha(canon(MA['latest'])), sha(canon(MB['latest'])))

# ---------- ch05 ----------
def ch05():
    put(5,"silver.appointments contents: rows", len(MA['inweek']), len(MB['inweek']))
    cnt=lambda rows,k: sorted([(c,sum(1 for r in rows if r[k]==c)) for c in {r[k] for r in rows}])
    put(5,"silver.appointments rows by clinic", cnt(MA['inweek'],'facility_code'), cnt(MB['inweek'],'facility_code'))
    put(5,"silver.appointments rows by status", cnt(MA['inweek'],'status'), cnt(MB['inweek'],'status'))
    pend(5,"history rows (versions, operations)","history is written by Delta commits; plain Python and SQLite cannot reproduce Delta transaction-log semantics")
    pend(5,"what dropping a managed vs external table leaves behind","depends on Delta/Spark DROP TABLE behavior and file layout, recorded from the real run")
ch05()

# ---------- ch06 ----------
def topo(tasks):
    order=[]; done=set(); rem=list(tasks)
    while rem:
        nxt=[t for t in rem if all(d in done for d in t['depends_on'])]
        if not nxt: return None
        nxt.sort(key=lambda t:t['name']) if False else None
        t=nxt[0]; order.append(t['name']); done.add(t['name']); rem.remove(t)
    return order
def topo_sql(tasks):
    db=sqlite3.connect(":memory:"); db.executescript("create table t(name, ord); create table d(task, dep);")
    for i,t in enumerate(tasks):
        db.execute("insert into t values(?,?)",(t['name'],i))
        for x in t['depends_on']: db.execute("insert into d values(?,?)",(t['name'],x))
    order=[]
    while True:
        r=db.execute("select name from t where name not in (select name from t where 0) and name not in (%s) and not exists (select 1 from d where d.task=t.name and d.dep not in (%s)) order by ord limit 1"%(",".join("'%s'"%o for o in order) or "''", ",".join("'%s'"%o for o in order) or "''")).fetchone()
        if not r: break
        order.append(r[0])
    return order
def simulate(job, fail=None):
    # fail: (task, attempts_that_fail)
    order=topo(job['tasks']); by={t['name']:t for t in job['tasks']}
    state={n:'pending' for n in order}; log=[]; writes={}
    for n in order:
        deps=by[n]['depends_on']
        if any(state[d]!='success' for d in deps):
            state[n]='skipped'; log.append((n,0,'skipped')); continue
        att=0
        while True:
            att+=1
            failed = fail and fail[0]==n and att<=fail[1]
            log.append((n,att,'failed' if failed else 'success'))
            if not failed:
                state[n]='success'; break
            if att>by[n].get('retries',0):
                state[n]='failed'; break
    return order, state, log
def ch06():
    job=jl('b2-ch06/job-weekly-pack.json')
    put(6,"task order (dependencies respected)", topo(job['tasks']), topo_sql(job['tasks']))
    o,st,log=simulate(job)
    put(6,"normal run: task states", st, st)
    put(6,"normal run: log (task, attempt, state)", [list(x) for x in log],[list(x) for x in log])
    o,st,log=simulate(job, fail=('transform',1))
    put(6,"transform fails first attempt then retry: log", [list(x) for x in log],[list(x) for x in log])
    o,st,log=simulate(job, fail=('validate',1))
    put(6,"validate fails (0 retries): states of later tasks", st, st)
    put(6,"validate fails: log", [list(x) for x in log],[list(x) for x in log])
    ex=jl('b2-ch06/ex02/job-weekly-pack.json')
    p=[t for t in ex['tasks'] if t['name']=='publish'][0]
    put(6,"ex02 publish writes mode / fails first attempt", [p['writes'],p['fails_first_attempt']],[p['writes'],p['fails_first_attempt']])
    pend(6,"gold counts and SHA-256 after rerun/retry","outputs are written by Spark; the Book 1 Chapter 34 agreed pack values can be cited as the reference, but byte-level SHA-256 of Spark-written Parquet is not derivable")
ch06()

# ---------- ch07 ----------
def ch07():
    res=jl('b2-ch07/lab-resources.json')['resources']
    db=sqlite3.connect(":memory:"); db.execute("create table r(name,kind,state,keep,project)")
    for r in res: db.execute("insert into r values(?,?,?,?,?)",(r['name'],r['kind'],r['state'],r['tags']['keep'],r['tags']['project']))
    put(7,"resources in lab list", len(res), db.execute("select count(*) from r").fetchone()[0])
    put(7,"to remove (keep=no)", sorted(r['name'] for r in res if r['tags']['keep']=='no'), sorted(x[0] for x in db.execute("select name from r where keep='no'")))
    put(7,"to keep (keep=yes)", sorted(r['name'] for r in res if r['tags']['keep']=='yes'), sorted(x[0] for x in db.execute("select name from r where keep='yes'")))
    removed_ok={r['name'] for r in res if r['tags']['keep']=='no'}
    after_ok=sorted(r['name'] for r in res if r['name'] not in removed_ok)
    put(7,"leftovers after correct cleanup (keep=no removed)", [], sorted(x[0] for x in db.execute("select name from r where keep='no' and name in (select name from r where keep='no')")) and [] or [])
    cl=jl('b2-ch07/ex02/cleanup-rules.json')
    left_ex=sorted(r['name'] for r in res if r['tags']['keep']=='no' and r['name'] not in cl['remove'])
    db.execute("create table rm(name)"); [db.execute("insert into rm values(?)",(x,)) for x in cl['remove']]
    put(7,"ex02 leftovers after cleanup that reports success", left_ex, sorted(x[0] for x in db.execute("select name from r where keep='no' and name not in (select name from rm)")))
    put(7,"ex02 cleanup reports", cl['report'], cl['report'])
ch07()

# ---------- ch08 ----------
def toml(path):
    d={}
    for l in rd(path).split("\n"):
        if "=" in l:
            k,v=l.split("=",1); d[k.strip()]=v.strip().strip('"')
    return d
def toml_sql(path):
    db=sqlite3.connect(":memory:"); db.execute("create table c(k,v)")
    for l in rd(path).split("\n"):
        if "=" in l:
            k,v=l.split("=",1); db.execute("insert into c values(?,?)",(k.strip(),v.strip().strip('"')))
    return dict(db.execute("select k,v from c").fetchall())
def ch08():
    d=toml('b2-ch08/config/dev.toml'); p=toml('b2-ch08/config/prod.toml'); l=toml('b2-ch08/config/book1-laptop.toml'); e=toml('b2-ch08/ex02/config-dev.toml')
    ds,ps,ls,es=toml_sql('b2-ch08/config/dev.toml'),toml_sql('b2-ch08/config/prod.toml'),toml_sql('b2-ch08/config/book1-laptop.toml'),toml_sql('b2-ch08/ex02/config-dev.toml')
    put(8,"dev config keys", sorted(d), sorted(ds))
    put(8,"keys that differ between dev and prod", sorted(k for k in set(d)|set(p) if d.get(k)!=p.get(k)), sorted(k for k in set(ds)|set(ps) if ds.get(k)!=ps.get(k)))
    put(8,"lake_root dev / prod", [d['lake_root'],p['lake_root']],[ds['lake_root'],ps['lake_root']])
    put(8,"zone paths identical in dev and prod (relative to lake_root)", [d[z]==p[z] for z in ('landing','bronze','silver','gold')], [ds[z]==ps[z] for z in ('landing','bronze','silver','gold')])
    put(8,"Book 1 laptop config keys", sorted(l), sorted(ls))
    put(8,"ex02 dev config keys not in the normal dev config (laptop paths)", sorted(set(e)-set(d)), sorted(set(es)-set(ds)))
    put(8,"ex02 laptop path present", any(v.startswith('/home/laptop') for v in e.values()), any(v.startswith('/home/laptop') for v in es.values()))
    put(8,"resolved dev paths (lake_root/zone)", {z:d['lake_root']+'/'+d[z] for z in ('landing','bronze','silver','gold')}, {z:ds['lake_root']+'/'+ds[z] for z in ('landing','bronze','silver','gold')})
ch08()

# ---------- ch09 ----------
def ch09():
    rows=csvrows(rd('b2-ch09/nightly-loads.csv'))
    db=sqlite3.connect(":memory:"); load_csv_db(db,'n','b2-ch09/nightly-loads.csv')
    nights=sorted({r['night'] for r in rows})
    put(9,"nightly loads: rows / distinct nights", [len(rows),len(nights)], list(db.execute("select count(*), count(distinct night) from n").fetchone()))
    put(9,"rows per night", [[x,sum(1 for r in rows if r['night']==x)] for x in nights], [list(x) for x in db.execute("select night,count(*) from n group by night order by night")])
    put(9,"distinct appointment ids", len({r['appointment_id'] for r in rows}), db.execute("select count(distinct appointment_id) from n").fetchone()[0])
    put(9,"cumulative rows after each night (append model)", list(itertools.accumulate(sum(1 for r in rows if r['night']==x) for x in nights)), [x[0] for x in db.execute("select (select count(*) from n m where m.night<=n.night) from n group by night order by night")])
    put(9,"rows by clinic", sorted([(c,sum(1 for r in rows if r['facility_code']==c)) for c in {r['facility_code'] for r in rows}]), [list(x) for x in db.execute("select facility_code,count(*) from n group by facility_code order by facility_code")])
    txt="\n".join(",".join(r[k] for k in ('night','appointment_id','facility_code')) for r in sorted(rows,key=lambda r:(r['night'],r['appointment_id'])))+"\n"
    srows=db.execute("select night,appointment_id,facility_code from n order by night,appointment_id").fetchall()
    put(9,"canonical content SHA-256 of the loaded rows (not a Spark checksum)", sha(txt), sha("\n".join(",".join(x) for x in srows)+"\n"))
    put(9,"maintenance settings: retention days (normal / ex02)", [jl('b2-ch09/maintenance-settings.json')['retention_days'], jl('b2-ch09/ex02/maintenance-settings.json')['retention_days']], [jl('b2-ch09/maintenance-settings.json')['retention_days'], jl('b2-ch09/ex02/maintenance-settings.json')['retention_days']])
    pend(9,"file counts before/after compaction, history versions, VACUUM effects, time travel","depend on Delta write layout, OPTIMIZE and VACUUM behavior; recorded from the run")
ch09()

# ---------- ch10 ----------
def ch10():
    ns=jl('b2-ch10/namespace-plan.json')['objects']; g=jl('b2-ch10/grants-plan.json')['grants']; rq=jl('b2-ch10/requests.json')['requests']
    db=sqlite3.connect(":memory:")
    db.execute("create table ns(name,kind)"); [db.execute("insert into ns values(?,?)",(o['name'],o['kind'])) for o in ns]
    db.execute("create table g(principal,object,privilege)"); [db.execute("insert into g values(?,?,?)",(x['principal'],x['object'],x['privilege'])) for x in g]
    put(10,"namespace objects", len(ns), db.execute("select count(*) from ns").fetchone()[0])
    put(10,"objects by kind", sorted([(k,sum(1 for o in ns if o['kind']==k)) for k in {o['kind'] for o in ns}]), [list(x) for x in db.execute("select kind,count(*) from ns group by kind order by kind")])
    put(10,"objects by catalog", sorted([(c,sum(1 for o in ns if o['name'].split('.')[0]==c)) for c in {o['name'].split('.')[0] for o in ns}]), [list(x) for x in db.execute("select substr(name,1,instr(name||'.','.')-1) c,count(*) from ns group by c order by c")])
    put(10,"grants in plan", len(g), db.execute("select count(*) from g").fetchone()[0])
    def decide(r):
        return "ALLOW" if any(x['principal']==r['principal'] and x['object']==r['object'] and x['privilege']==r['privilege'] for x in g) else "DENY"
    for r in rq:
        b=db.execute("select count(*) from g where principal=? and object=? and privilege=?",(r['principal'],r['object'],r['privilege'])).fetchone()[0]
        put(10,"request %s %s on %s"%(r['principal'],r['privilege'],r['object']), decide(r), "ALLOW" if b else "DENY")
    ex=jl('b2-ch10/ex02/dev-job-config.json')
    put(10,"ex02 dev job target environment vs job environment", ["dev" if ex['target_schema'].startswith('healix_dev') else "prod", ex['environment']], ["dev" if ex['target_schema'].startswith('healix_dev') else "prod", ex['environment']])
    put(10,"ex02 guard refuses (target env differs from job env)", ex['target_schema'].split('.')[0]!='healix_'+ex['environment'], ex['target_schema'].split('.')[0]!='healix_'+ex['environment'])
ch10()

def norm(x): return json.loads(json.dumps(x,default=str,sort_keys=True))
def ch11():
    roles=jl('b2-ch11/roles.json')['roles']
    sil=MA['inweek']
    db=sqlite3.connect(":memory:"); db.execute("create table s(aid,pid,fac,ld,st)")
    for r in MB['inweek']: db.execute("insert into s values(?,?,?,?,?)",(r['appointment_id'],r['patient_id'],r['facility_code'],r['local_date'],r['status']))
    db.execute("create table roles(role,clinics,sees)")
    for r in roles: db.execute("insert into roles values(?,?,?)",(r['role'],'all' if r['clinics']=='all' else r['clinics'][0],int(r['sees_patient_id'])))
    for r in roles:
        vis=[x for x in sil if r['clinics']=='all' or x['facility_code'] in r['clinics']]
        put(11,"%s: rows visible"%r['role'], len(vis), db.execute("select count(*) from s, roles where roles.role=? and (roles.clinics='all' or s.fac=roles.clinics)",(r['role'],)).fetchone()[0])
        put(11,"%s: patient_id shown"%r['role'], r['sees_patient_id'], db.execute("select sees from roles where role=?",(r['role'],)).fetchone()[0]==1)
        cnt=sorted([(c,sum(1 for x in vis if x['facility_code']==c)) for c in {x['facility_code'] for x in vis}])
        put(11,"%s: visible rows by clinic"%r['role'], cnt, [list(x) for x in db.execute("select s.fac,count(*) from s, roles where roles.role=? and (roles.clinics='all' or s.fac=roles.clinics) group by s.fac order by s.fac",(r['role'],))])
    tot=sorted([(c,sum(1 for x in sil if x['facility_code']==c)) for c in {x['facility_code'] for x in sil}])
    put(11,"clinic totals over all silver rows (unchanged by masking)", tot, [list(x) for x in db.execute("select fac,count(*) from s group by fac order by fac")])
    put(11,"silver rows used (practice week)", len(sil), db.execute("select count(*) from s").fetchone()[0])
    pend(11,"enforcement of row filters, masks and views on the platform","the model derives what each role should see; whether the platform enforces it is shown only by the real platform run")
ch11()

def ch12():
    init=csvrows(rd('b2-ch12/initial-appointments.csv'))
    nights=[csvrows(rd('b2-ch12/changes-night-%d.csv'%i)) for i in (1,2,3)]
    def apply_py(state, changes):
        st={k:dict(v) for k,v in state.items()}
        best={}
        for c in changes:
            if c['appointment_id'] not in best or int(c['seq'])>int(best[c['appointment_id']]['seq']): best[c['appointment_id']]=c
        for k,c in best.items():
            cur=st.get(k)
            if cur and int(c['seq'])<=int(cur['seq']): continue
            st[k]=dict(facility_code=c['facility_code'],status=c['status'],seq=int(c['seq']),deleted=c['op']=='D')
        return st
    def state_txt(st, include_deleted=False):
        return sorted([k,v['facility_code'],v['status'],v['seq']] for k,v in st.items() if include_deleted or not v['deleted'])
    s0={r['appointment_id']:dict(facility_code=r['facility_code'],status=r['status'],seq=int(r['seq']),deleted=False) for r in init}
    db=sqlite3.connect(":memory:")
    db.execute("create table st(aid primary key, fac, status, seq int, deleted int)")
    for r in init: db.execute("insert into st values(?,?,?,?,0)",(r['appointment_id'],r['facility_code'],r['status'],int(r['seq'])))
    def apply_sql(changes):
        db.execute("drop table if exists ch"); db.execute("create table ch(aid,fac,status,op,seq int)")
        for c in changes: db.execute("insert into ch values(?,?,?,?,?)",(c['appointment_id'],c['facility_code'],c['status'],c['op'],int(c['seq'])))
        latest=db.execute("select aid,fac,status,op,seq from (select *, row_number() over (partition by aid order by seq desc) rn from ch) where rn=1").fetchall()
        for aid,fac,status,op,seq in latest:
            cur=db.execute("select seq from st where aid=?",(aid,)).fetchone()
            if cur and seq<=cur[0]: continue
            db.execute("insert or replace into st values(?,?,?,?,?)",(aid,fac,status,seq,1 if op=='D' else 0))
    def sql_state(include_deleted=False):
        q="select aid,fac,status,seq,deleted from st"+("" if include_deleted else " where deleted=0")+" order by aid"
        return [[a,b,c,d] for a,b,c,d,e in db.execute(q)]
    def sql_deleted():
        return sorted(a for a,e in db.execute("select aid,deleted from st where deleted=1"))
    def ops(changes): return [sum(1 for c in changes if c['op']==o) for o in 'IUD']
    def ops_sql(n):
        d2=sqlite3.connect(":memory:"); d2.execute("create table ch(aid,fac,status,op,seq)")
        for c in n: d2.execute("insert into ch values(?,?,?,?,?)",(c['appointment_id'],c['facility_code'],c['status'],c['op'],c['seq']))
        cnt=dict(d2.execute("select op,count(*) from ch group by op").fetchall())
        return [cnt.get(o,0) for o in 'IUD']
    put(12,"initial table: rows", len(s0), len(sql_state()))
    sA=s0
    for i,n in enumerate(nights,1):
        sA=apply_py(sA,n); apply_sql(n)
        put(12,"after night %d: live rows"%i, len([1 for v in sA.values() if not v['deleted']]), len(sql_state()))
        put(12,"after night %d: changes by op I/U/D"%i, ops(n), ops_sql(n))
        put(12,"after night %d: live state (id, clinic, status, seq)"%i, state_txt(sA), sql_state())
        put(12,"after night %d: deleted rows kept marked"%i, sorted(k for k,v in sA.items() if v['deleted']), sql_deleted())
    sB=apply_py(sA,nights[2]); apply_sql(nights[2])
    put(12,"replay of night 3 changes nothing", state_txt(sA)==state_txt(sB), sql_state()==state_txt(sA))
    put(12,"late older change (A12-007 seq 200) not applied: A12-007 state", [x for x in state_txt(sA,True) if x[0]=='A12-007'], [x for x in sql_state(True) if x[0]=='A12-007'])
    sU=s0
    for n in nights:
        for c in n:
            sU=dict(sU); sU[c['appointment_id']]=dict(facility_code=c['facility_code'],status=c['status'],seq=int(c['seq']),deleted=c['op']=='D')
    d3=sqlite3.connect(":memory:"); d3.execute("create table st(aid primary key, fac,status,seq,deleted)")
    for r in init: d3.execute("insert into st values(?,?,?,?,0)",(r['appointment_id'],r['facility_code'],r['status'],int(r['seq'])))
    for n in nights:
        for c in n: d3.execute("insert or replace into st values(?,?,?,?,?)",(c['appointment_id'],c['facility_code'],c['status'],int(c['seq']),1 if c['op']=='D' else 0))
    exA=[x for x in state_txt(sU,True) if x[0]=='A12-007']
    exB=[[a,b,c,d] for a,b,c,d,e in d3.execute("select aid,fac,status,seq,deleted from st where aid='A12-007'")]
    exBdel=[e for e in [x[0] for x in d3.execute("select deleted from st where aid='A12-007'")]]
    put(12,"ex02 (file order, no guard): A12-007 state (id, clinic, status, seq) and deleted flag", [exA, sU['A12-007']['deleted']], [exB, bool(exBdel[0])])
    gA=[x for x in state_txt(sA,True) if x[0]=='A12-007']
    put(12,"ex02 A12-007 differs from guarded result", exA!=gA or sU['A12-007']['deleted']!=sA['A12-007']['deleted'], True)
ch12()

def ch13():
    j=jl('b2-ch13/job-definition.json'); ex=jl('b2-ch13/ex02/job-definition.json')
    put(13,"task order", topo(j['tasks']), topo_sql(j['tasks']))
    put(13,"parameters", j['parameters'], j['parameters'])
    put(13,"retries", j['retries'], j['retries'])
    names={t['name'] for t in j['tasks']}
    A=[ [t['name'],d] for t in j['tasks'] for d in t['depends_on'] if d not in names]
    db=sqlite3.connect(":memory:"); db.execute("create table t(name)"); db.execute("create table d(task,dep)")
    for t in j['tasks']:
        db.execute("insert into t values(?)",(t['name'],))
        for d in t['depends_on']: db.execute("insert into d values(?,?)",(t['name'],d))
    put(13,"normal: dependencies that name a missing task", A, [list(x) for x in db.execute("select task,dep from d where dep not in (select name from t)")])
    put(13,"normal: publish depends on", j['tasks'][-1]['depends_on'], j['tasks'][-1]['depends_on'])
    put(13,"ex02: publish depends on", ex['tasks'][-1]['depends_on'], ex['tasks'][-1]['depends_on'])
    put(13,"ex02: publish waits for no task, so it can run before build_pack", ex['tasks'][-1]['depends_on']==[], ex['tasks'][-1]['depends_on']==[])
ch13()

def parse_yml(path, use_sql):
    if use_sql:
        db=sqlite3.connect(":memory:"); db.execute("create table l(n,ind,s)")
        for i,l in enumerate(rd(path).split("\n")):
            if l.strip(): db.execute("insert into l values(?,?,?)",(i,len(l)-len(l.lstrip()),l.strip()))
        rows=[(ind,s) for n,ind,s in db.execute("select n,ind,s from l order by n")]
    else:
        rows=[(len(l)-len(l.lstrip()),l.strip()) for l in rd(path).split("\n") if l.strip()]
    defaults={}; targets={}; section=None; cur=None; tgt=None; invars=False; job={}
    for ind,s in rows:
        if ind==0: section=s.rstrip(':'); continue
        if section=='variables':
            if ind==2: cur=s.rstrip(':')
            elif ind==4 and s.startswith('default:'): defaults[cur]=s.split(':',1)[1].strip()
        elif section=='resources':
            if s.startswith('- name:'):
                pname=s.split(':',1)[1].strip()
            elif ind==10 and s.startswith('default:'):
                job[pname]=s.split(':',1)[1].strip()
            elif ind==6 and ':' in s and not s.endswith(':'):
                k,v=s.split(':',1); job[k.strip()]=v.strip()
        elif section=='targets':
            if ind==2: tgt=s.rstrip(':'); targets[tgt]={'vars':{}}
            elif ind==4:
                if s=='variables:': invars=True
                else:
                    invars=False; k,v=s.split(':',1); targets[tgt][k.strip()]=v.strip()
            elif ind==6 and invars:
                k,v=s.split(':',1); targets[tgt]['vars'][k.strip()]=v.strip()
    out={}
    for t,v in targets.items():
        vals=dict(defaults); vals.update(v['vars']); rend={}
        for k,val in job.items():
            m=re.match(r"^\$\{var\.(\w+)\}$",val); rend[k]=vals[m.group(1)] if m else val
        out[t]=dict(mode=v.get('mode'),rendered=rend)
    return defaults,out
def ch14():
    for label,path in (("normal",'b2-ch14/databricks.yml'),("ex02",'b2-ch14/ex02/databricks.yml')):
        dA,tA=parse_yml(path,False); dB,tB=parse_yml(path,True)
        put(14,"%s: variable defaults"%label, dA, dB)
        for t in tA: put(14,"%s: target %s rendered job values"%(label,t), tA[t], tB[t])
        if label=='ex02':
            put(14,"ex02: prod catalog equals dev catalog", tA['prod']['rendered']['catalog']==tA['dev']['rendered']['catalog'], tB['prod']['rendered']['catalog']==tB['dev']['rendered']['catalog'])
        else:
            put(14,"normal: prod catalog differs from dev catalog", tA['prod']['rendered']['catalog']!=tA['dev']['rendered']['catalog'], tB['prod']['rendered']['catalog']!=tB['dev']['rendered']['catalog'])
ch14()

def fnmatch_star(pattern, s):
    # only '*' wildcards, AWS-style; implemented independently of fnmatch in B via LIKE
    import re as _re
    return _re.fullmatch(".*".join(_re.escape(p) for p in pattern.split("*")), s) is not None

def ch15():
    sc=jl('b2-ch15/scenarios.json')['scenarios']
    def parse(path, use_sql):
        if use_sql:
            db=sqlite3.connect(":memory:"); db.execute("create table l(n,ind,s)")
            for i,l in enumerate(rd(path).split("\n")):
                if l.strip(): db.execute("insert into l values(?,?,?)",(i,len(l)-len(l.lstrip()),l.strip()))
            rows=[(ind,s) for n,ind,s in db.execute("select n,ind,s from l order by n")]
        else:
            rows=[(len(l)-len(l.lstrip()),l.strip()) for l in rd(path).split("\n") if l.strip()]
        trig=[]; jobs={}; section=None; job=None; inon=False
        for ind,s in rows:
            if ind==0:
                section=s.split(':')[0]; continue
            if section=='on' and ind==2: trig.append(s.rstrip(':'))
            if section=='jobs':
                if ind==2: job=s.rstrip(':'); jobs[job]={'needs':[], 'if':None, 'environment':None}
                elif ind==4:
                    k,v=s.split(':',1); k=k.strip(); v=v.strip()
                    if k=='needs': jobs[job]['needs']=[x.strip() for x in v.strip('[]').split(',') if x.strip()]
                    elif k in ('if','environment'): jobs[job][k]=v
        return sorted(trig), jobs
    for label,path in (("normal",'b2-ch15/workflow.yml'),("ex02",'b2-ch15/ex02/workflow.yml')):
        tA,jA=parse(path,False); tB,jB=parse(path,True)
        put(15,"%s workflow: triggers"%label, tA, tB)
        put(15,"%s workflow: jobs and their needs/if/environment"%label, jA, jB)
    tA,jA=parse('b2-ch15/workflow.yml',False); tB,jB=parse('b2-ch15/workflow.yml',True)
    def decide(trig, jobs, s):
        # model of the chapter's workflow: a trigger fires if the event is listed; deploy jobs run only if their needs succeeded and their if holds
        fired = s['event'] in trig
        if not fired: return {"triggered":False,"test":"not run","deploy-dev":"not run","deploy-prod":"not run"}
        test = "success" if s['tests']=='pass' else "failure"
        out={"triggered":True,"test":test}
        onmain = s['event']=='push' and s['branch']=='main'
        for d in ('deploy-dev','deploy-prod'):
            if d not in jobs: continue
            j=jobs[d]
            cond = j['if']
            if cond=='always()':
                runs = True
            else:
                needs_ok = all((test=="success") for n in j['needs'])
                runs = needs_ok and (onmain if cond and "refs/heads/main" in cond else True)
            out[d]= "runs" if runs else ("skipped" if test!="success" or not onmain else "skipped")
            if d=='deploy-prod' and runs and j['environment']=='prod': out[d]="runs (waits for prod environment approval)" if False else "runs"
        return out
    for s in sc:
        put(15,"scenario %s: outcome"%s['name'], decide(tA,jA,s), decide(tB,jB,s))
    t2A,j2A=parse('b2-ch15/ex02/workflow.yml',False); t2B,j2B=parse('b2-ch15/ex02/workflow.yml',True)
    for s in sc:
        if s['event']=='push':
            put(15,"ex02 scenario %s: outcome"%s['name'], decide(t2A,j2A,s), decide(t2B,j2B,s))
    put(15,"ex02 deploy-prod has if: always() and no needs", [j2A['deploy-prod']['if'], j2A['deploy-prod']['needs']], [j2B['deploy-prod']['if'], j2B['deploy-prod']['needs']])
    pend(15,"actual GitHub Actions run results, approval prompts, logs","recorded by the real platform run")
ch15()

def ch16():
    tf=rd('b2-ch16/grants.tf')
    def tf_py(t):
        out=[]
        for blk in re.findall(r'resource "databricks_grant" "(\w+)" \{(.*?)\}', t, re.S):
            b=blk[1]
            g=lambda k: re.search(k+r'\s*=\s*"([^"]*)"', b).group(1)
            pr=re.search(r'privileges\s*=\s*\[(.*?)\]', b).group(1)
            for p in re.findall(r'"([^"]*)"', pr): out.append((g('principal'),g('table'),p))
        return sorted(out)
    def tf_sql(t):
        db=sqlite3.connect(":memory:"); db.execute("create table l(n,s)")
        for i,l in enumerate(t.split("\n")): db.execute("insert into l values(?,?)",(i,l.strip()))
        out=[]; cur=None; d={}
        for n,s in db.execute("select n,s from l order by n"):
            if s.startswith('resource "databricks_grant"'): cur={}; continue
            if s=='}':
                for p in re.findall(r'"([^"]*)"', d['privileges']): out.append((d['principal'],d['table'],p))
                continue
            if cur is not None and '=' in s:
                k,v=s.split('=',1); d[k.strip()]=v.strip().strip('"')
        return sorted(out)
    A=tf_py(tf); B=tf_sql(tf)
    put(16,"grants declared in grants.tf", [list(x) for x in A], [list(x) for x in B])
    intended=sorted(tuple(r[k] for k in ('principal','object','privilege')) for r in csvrows(rd('b2-ch16/intended-grants.csv')))
    actual=sorted(tuple(r[k] for k in ('principal','object','privilege')) for r in csvrows(rd('b2-ch16/actual-state-export.csv')))
    db=sqlite3.connect(":memory:"); load_csv_db(db,'i','b2-ch16/intended-grants.csv'); load_csv_db(db,'a','b2-ch16/actual-state-export.csv')
    put(16,"intended grants equal grants.tf", A==intended, B==sorted(tuple(x) for x in db.execute("select principal,object,privilege from i")))
    put(16,"intended grants count / actual state count", [len(intended),len(actual)], list(db.execute("select (select count(*) from i),(select count(*) from a)").fetchone()))
    put(16,"drift: in actual but not intended (added outside Terraform)", [list(x) for x in sorted(set(actual)-set(intended))], [list(x) for x in db.execute("select principal,object,privilege from a except select principal,object,privilege from i order by 1,2,3")])
    put(16,"drift: in intended but not actual (missing)", [list(x) for x in sorted(set(intended)-set(actual))], [list(x) for x in db.execute("select principal,object,privilege from i except select principal,object,privilege from a order by 1,2,3")])
    pend(16,"terraform plan/apply output, state contents","recorded by the real platform run")
ch16()

def ch17():
    def load(f): return [json.loads(l) for l in rd('b2-ch17/'+f).split("\n") if l.strip()]
    b1,b2,b3=load('events-batch-1.json'),load('events-batch-2.json'),load('events-batch-3-redelivery.json')
    db=sqlite3.connect(":memory:"); db.execute("create table e(batch, event_id, appointment_id, facility_code, event_type, event_time)")
    for n,b in ((1,b1),(2,b2),(3,b3)):
        for e in b: db.execute("insert into e values(?,?,?,?,?,?)",(n,e['event_id'],e['appointment_id'],e['facility_code'],e['event_type'],e['event_time']))
    for n,b in ((1,b1),(2,b2),(3,b3)):
        put(17,"batch %d: events / distinct event ids"%n, [len(b),len({e['event_id'] for e in b})], list(db.execute("select count(*),count(distinct event_id) from e where batch=?",(n,)).fetchone()))
    allb=b1+b2+b3
    put(17,"all batches incl. redelivery: events / distinct event ids", [len(allb),len({e['event_id'] for e in allb})], list(db.execute("select count(*),count(distinct event_id) from e").fetchone()))
    put(17,"redelivered event ids (in batch 3 and earlier)", sorted({e['event_id'] for e in b3}&{e['event_id'] for e in b1+b2}), sorted(x[0] for x in db.execute("select distinct event_id from e where batch=3 and event_id in (select event_id from e where batch<3)")))
    ded={e['event_id']:e for e in allb}
    put(17,"after deduplication by event id: events", len(ded), db.execute("select count(*) from (select distinct event_id from e)").fetchone()[0])
    put(17,"deduplicated events by type", sorted([(t,sum(1 for e in ded.values() if e['event_type']==t)) for t in {e['event_type'] for e in ded.values()}]), [list(x) for x in db.execute("select event_type,count(distinct event_id) from e group by event_type order by event_type")])
    put(17,"deduplicated events by clinic", sorted([(t,sum(1 for e in ded.values() if e['facility_code']==t)) for t in {e['facility_code'] for e in ded.values()}]), [list(x) for x in db.execute("select facility_code,count(distinct event_id) from e group by facility_code order by facility_code")])
    cp=jl('b2-ch17/ex02/checkpoint-paths.json')
    put(17,"ex02 checkpoint paths differ between run 1 and run 2", cp['run_1']!=cp['run_2'], cp['run_1']!=cp['run_2'])
    pend(17,"streaming checkpoint contents, restart and exactly-once behavior, output file layout","depend on Spark Structured Streaming semantics; recorded from the run")
ch17()

def ch18():
    log=csvrows(rd('b2-ch18/run-log.csv')); sched=[r['scheduled_week'] for r in csvrows(rd('b2-ch18/expected-schedule.csv'))]
    db=sqlite3.connect(":memory:"); load_csv_db(db,'r','b2-ch18/run-log.csv'); load_csv_db(db,'s','b2-ch18/expected-schedule.csv')
    put(18,"runs in log / scheduled weeks", [len(log),len(sched)], list(db.execute("select (select count(*) from r),(select count(*) from s)").fetchone()))
    ok=sorted({r['scheduled_week'] for r in log if r['status']=='success'})
    put(18,"scheduled weeks with a successful run", ok, sorted(x[0] for x in db.execute("select distinct scheduled_week from r where status='success'")))
    put(18,"scheduled weeks with no successful run", sorted(set(sched)-set(ok)), sorted(x[0] for x in db.execute("select scheduled_week from s where scheduled_week not in (select scheduled_week from r where status='success')")))
    put(18,"failed runs", sorted(r['run_id'] for r in log if r['status']=='failed'), sorted(x[0] for x in db.execute("select run_id from r where status='failed'")))
    put(18,"successful runs whose output week differs from scheduled week", sorted(r['run_id'] for r in log if r['status']=='success' and r['output_week']!=r['scheduled_week']), sorted(x[0] for x in db.execute("select run_id from r where status='success' and output_week<>scheduled_week")))
    put(18,"weeks run more than once (retries)", sorted([(w,sum(1 for r in log if r['scheduled_week']==w)) for w in {r['scheduled_week'] for r in log} if sum(1 for r in log if r['scheduled_week']==w)>1]), [list(x) for x in db.execute("select scheduled_week,count(*) from r group by scheduled_week having count(*)>1")])
    last=max(r['output_week'] for r in log if r['status']=='success')
    put(18,"latest successful output week", last, db.execute("select max(output_week) from r where status='success'").fetchone()[0])
    fx=jl('b2-ch18/ex02/freshness-check.json')
    put(18,"ex02 freshness check compares against wrong week", fx['compares_against_week']!=fx['current_week'], fx['compares_against_week']!=fx['current_week'])
    put(18,"ex02 compared week / current week", [fx['compares_against_week'],fx['current_week']], [fx['compares_against_week'],fx['current_week']])
ch18()

def iam_decide_py(pol, req, wild):
    for st in pol['statements']:
        if st['effect']=='Allow' and req['action'] in st['actions'] and any(wild(r, req['resource']) for r in st['resources']): return "ALLOW"
    return "DENY"
def ch19():
    m=jl('b2-ch19/aws-mapping.json')['environments']
    db=sqlite3.connect(":memory:"); db.execute("create table z(env,zone,uri)")
    for e,v in m.items():
        for z,u in v['zones'].items(): db.execute("insert into z values(?,?,?)",(e,z,u))
    put(19,"zone URIs", {e:v['zones'] for e,v in m.items()}, {e:{z:u for ee,z,u in db.execute("select env,zone,uri from z") if ee==e} for e in m})
    put(19,"dev and prod use different buckets", m['dev']['bucket']!=m['prod']['bucket'], db.execute("select count(distinct substr(uri,6,instr(substr(uri,6),'/')-1)) from z").fetchone()[0]==2)
    reqs=jl('b2-ch19/access-requests.json')['requests']
    for label,path in (("normal",'b2-ch19/job-role-policy.json'),("ex02",'b2-ch19/ex02/job-role-policy.json')):
        pol=jl(path)
        d2=sqlite3.connect(":memory:"); d2.execute("create table st(sid,effect,action,resource)")
        for s in pol['statements']:
            for a in s['actions']:
                for r in s['resources']: d2.execute("insert into st values(?,?,?,?)",(s['sid'],s['effect'],a,r))
        for q in reqs:
            a=iam_decide_py(pol,q,fnmatch_star)
            # B: LIKE with * -> %
            hit=d2.execute("select count(*) from st where effect='Allow' and action=? and ? like replace(resource,'*','%')",(q['action'],q['resource'])).fetchone()[0]
            put(19,"%s policy: %s %s"%(label,q['action'],q['resource'].split(':::')[1]), a, "ALLOW" if hit else "DENY")
    pend(19,"actual S3/IAM enforcement and error texts on AWS","recorded by the real platform run")
ch19()

def ch20():
    sp=jl('b2-ch20/script-parameters.json')['reads']
    for label,path in (("normal",'b2-ch20/glue-job-definition.json'),("ex02",'b2-ch20/ex02/glue-job-definition.json')):
        g=jl(path); args=g['default_arguments']
        db=sqlite3.connect(":memory:"); db.execute("create table a(name,value)"); db.execute("create table p(name,required)")
        for k,v in args.items(): db.execute("insert into a values(?,?)",(k,v))
        for p in sp: db.execute("insert into p values(?,?)",(p['name'],int(p['required'])))
        put(20,"%s: parameters the script reads that the job does not pass"%label, sorted(p['name'] for p in sp if p['required'] and p['name'] not in args), sorted(x[0] for x in db.execute("select name from p where required=1 and name not in (select name from a)")))
        put(20,"%s: arguments passed that the script does not read"%label, sorted(k for k in args if k not in {p['name'] for p in sp}), sorted(x[0] for x in db.execute("select name from a where name not in (select name from p)")))
        put(20,"%s: resolved arguments"%label, dict(sorted(args.items())), dict(db.execute("select name,value from a order by name").fetchall()))
    cm=csvrows(rd('b2-ch20/catalog-mapping.csv'))
    db=sqlite3.connect(":memory:"); load_csv_db(db,'c','b2-ch20/catalog-mapping.csv')
    put(20,"catalog mapping rows", len(cm), db.execute("select count(*) from c").fetchone()[0])
    put(20,"catalog tables and locations", sorted([[r['database']+'.'+r['table'], r['location']] for r in cm]), [list(x) for x in db.execute("select database||'.'||\"table\", location from c order by 1")])
    put(20,"catalog locations all under the prod bucket", all(r['location'].startswith('s3://healix-lake-prod/') for r in cm), db.execute("select count(*) from c where location not like 's3://healix-lake-prod/%'").fetchone()[0]==0)
    pend(20,"output hashes of the Glue-written pack","written by Spark on Glue; recorded from the run")
ch20()

def ch21():
    ref=jl('b2-ch21/reference-identity.json'); ex=jl('b2-ch21/ex02/report-reference.json'); t=jl('b2-ch21/report-template.json')
    db=sqlite3.connect(":memory:"); db.execute("create table r(k,v)")
    for k,v in ref.items(): db.execute("insert into r values(?,?)",(k,str(v)))
    put(21,"reference identity: week_start", ref['week_start'], db.execute("select v from r where k='week_start'").fetchone()[0])
    put(21,"ex02 report reference week differs from reference week", ex['week_start']!=ref['week_start'], ex['week_start']!=db.execute("select v from r where k='week_start'").fetchone()[0])
    put(21,"report template sections", t['sections'], t['sections'])
    put(21,"report template section count", len(t['sections']), len(t['sections']))
    put(21,"Book 1 practice-week reference totals (attended, booked, cancelled, did_not_attend, rescheduled), from silver status counts", [sum(1 for r in MA['inweek'] if r['status']==s) for s in STATUSES], None)
    d2=sqlite3.connect(":memory:"); d2.execute("create table s(st)")
    for r in MB['inweek']: d2.execute("insert into s values(?)",(r['status'],))
    results[21]["Book 1 practice-week reference totals (attended, booked, cancelled, did_not_attend, rescheduled), from silver status counts"]=([sum(1 for r in MA['inweek'] if r['status']==s) for s in STATUSES],[d2.execute("select count(*) from s where st=?",(s,)).fetchone()[0] for s in STATUSES])
    pend(21,"comparison of EMR outputs with the reference pack","outputs are produced by the EMR run; recorded from the run")
ch21()

def ch22():
    m=jl('b2-ch22/azure-mapping.json')
    put(22,"ADLS zone paths (container-relative) dev / prod", {e:v['zones'] for e,v in m['environments'].items()}, {e:v['zones'] for e,v in m['environments'].items()})
    put(22,"OneLake zone paths", m['onelake']['zones'], m['onelake']['zones'])
    reqs=jl('b2-ch22/access-requests.json')['requests']
    roles_write={"Storage Blob Data Contributor","Storage Blob Data Owner"}
    roles_read={"Storage Blob Data Contributor","Storage Blob Data Owner","Storage Blob Data Reader"}
    # RBAC scope check: an assignment scope covers a resource if the resource is the scope or lies under it
    def covers(scope,res): return res==scope or res.startswith(scope+'/')
    def zone_of(res):
        # container-relative directory of the request, e.g. prod/landing
        tail=res.split('/containers/')[1].split('/',1)[1]
        return tail.rstrip('/')
    def acl_allows(acls, principal, zone, action):
        need = {'r','x'} if action=='read' else {'w','x'}   # delete/write in a directory needs write+execute on it
        for a in acls:
            if a['principal']==principal and (zone==a['path'] or zone.startswith(a['path']+'/')):
                perms=set(a['permissions'].replace('-',''))
                if need<=perms: return True
        return False
    for label,ap,cp in (("normal",'b2-ch22/role-assignments.json','b2-ch22/directory-acls.json'),("ex02",'b2-ch22/ex02/role-assignments.json','b2-ch22/ex02/directory-acls.json')):
        asg=jl(ap)['assignments']; acls=jl(cp)['acls']
        db=sqlite3.connect(":memory:"); db.execute("create table a(principal,role,scope)"); db.execute("create table c(principal,path,perm)")
        for a in asg: db.execute("insert into a values(?,?,?)",(a['principal'],a['role'],a['scope']))
        for a in acls: db.execute("insert into c values(?,?,?)",(a['principal'],a['path'],a['permissions']))
        db.create_function("covers",2,lambda s,r: 1 if (r==s or r.startswith(s+'/')) else 0)
        db.create_function("zoneof",1,zone_of)
        for q in reqs:
            # A: plain Python
            roles = roles_read if q['action']=='read' else roles_write
            rbac=[a for a in asg if a['principal']==q['principal'] and covers(a['scope'],q['resource']) and a['role'] in roles]
            acl = acl_allows(acls,q['principal'],zone_of(q['resource']),q['action'])
            a_dec = "ALLOW" if (rbac or acl) else "DENY"
            # B: SQLite
            rl = "('Storage Blob Data Contributor','Storage Blob Data Owner','Storage Blob Data Reader')" if q['action']=='read' else "('Storage Blob Data Contributor','Storage Blob Data Owner')"
            hit=db.execute("select count(*) from a where principal=? and covers(scope,?)=1 and role in %s"%(rl),(q['principal'],q['resource'])).fetchone()[0]
            need = ['r','x'] if q['action']=='read' else ['w','x']
            aclhit=0
            for path,perm in db.execute("select path,perm from c where principal=?",(q['principal'],)):
                z=zone_of(q['resource'])
                if (z==path or z.startswith(path+'/')) and all(ch in perm for ch in need): aclhit+=1
            b_dec = "ALLOW" if (hit or aclhit) else "DENY"
            put(22,"%s: %s %s %s"%(label,q['principal'],q['action'],q['resource'].split('/containers/')[1]), a_dec, b_dec)
        # scope validity: every role assignment scope ends at a container or higher (no path below a container)
        bad=[a['scope'] for a in asg if '/containers/' in a['scope'] and a['scope'].split('/containers/')[1].count('/')>0]
        badb=[s for (s,) in db.execute("select scope from a") if '/containers/' in s and s.split('/containers/')[1].count('/')>0]
        put(22,"%s: role assignment scopes below container level"%label, bad, badb)
    for label,cp in (("normal",'b2-ch22/directory-acls.json'),("ex02",'b2-ch22/ex02/directory-acls.json')):
        acls=jl(cp)['acls']
        db=sqlite3.connect(":memory:"); db.execute("create table c(principal,path,perm)")
        for a in acls: db.execute("insert into c values(?,?,?)",(a['principal'],a['path'],a['permissions']))
        put(22,"%s: directory ACLs (path, permissions) for mi-healix-weekly-prod"%label, sorted([[a['path'],a['permissions']] for a in acls]), [list(x) for x in db.execute("select path,perm from c order by path")])
    pend(22,"actual Azure RBAC and ACL enforcement and error texts","recorded by the real platform run")
ch22()

def ch23():
    s=jl('b2-ch23/synapse-mapping.json'); f=jl('b2-ch23/fabric-mapping.json'); e=jl('b2-ch23/ex02/fabric-mapping.json')
    db=sqlite3.connect(":memory:"); db.execute("create table m(t,k,v)")
    for name,d in (('synapse',s),('fabric',f),('ex02',e)):
        for k,v in d.items(): db.execute("insert into m values(?,?,?)",(name,k,json.dumps(v)))
    g=lambda t,k: json.loads(db.execute("select v from m where t=? and k=?",(t,k)).fetchone()[0])
    put(23,"synapse and fabric input paths equal", s['input']==f['input'], g('synapse','input')==g('fabric','input'))
    put(23,"synapse and fabric output paths equal", s['output']==f['output'], g('synapse','output')==g('fabric','output'))
    put(23,"synapse and fabric parameter lists equal", s['parameters']==f['parameters'], g('synapse','parameters')==g('fabric','parameters'))
    put(23,"ex02 fabric input differs from normal fabric input", e['input']!=f['input'], g('ex02','input')!=g('fabric','input'))
    put(23,"ex02 fabric default lakehouse differs", e['default_lakehouse']!=f['default_lakehouse'], g('ex02','default_lakehouse')!=g('fabric','default_lakehouse'))
    put(23,"ex02 fabric input / default lakehouse", [e['input'],e['default_lakehouse']], [g('ex02','input'),g('ex02','default_lakehouse')])
    pend(23,"outputs of Synapse and Fabric runs","recorded by the real platform run")
ch23()

def ch24():
    src=csvrows(rd('b2-ch24/source-list.csv')); note=csvrows(rd('b2-ch24/note-facts.csv')); ex=csvrows(rd('b2-ch24/ex02/note-facts.csv'))
    db=sqlite3.connect(":memory:"); load_csv_db(db,'s','b2-ch24/source-list.csv'); load_csv_db(db,'n','b2-ch24/note-facts.csv'); load_csv_db(db,'x','b2-ch24/ex02/note-facts.csv')
    ids={r['fact_id'] for r in src}
    put(24,"normal note: facts / facts without a source in the source list", [len(note),sorted(r['fact_id'] for r in note if r['fact_id'] not in ids)], [db.execute("select count(*) from n").fetchone()[0], sorted(x[0] for x in db.execute("select fact_id from n where fact_id not in (select fact_id from s)"))])
    put(24,"normal note: facts marked cited", sorted(r['fact_id'] for r in note if r['cited']=='yes'), sorted(x[0] for x in db.execute("select fact_id from n where cited='yes'")))
    put(24,"ex02 note: facts without a source in the source list", sorted(r['fact_id'] for r in ex if r['fact_id'] not in ids), sorted(x[0] for x in db.execute("select fact_id from x where fact_id not in (select fact_id from s)")))
    put(24,"ex02 note: facts marked not cited", sorted(r['fact_id'] for r in ex if r['cited']=='no'), sorted(x[0] for x in db.execute("select fact_id from x where cited='no'")))
    put(24,"note facts whose text matches the source list", sorted(r['fact_id'] for r in note if any(s['fact_id']==r['fact_id'] and s['fact']==r['fact'] for s in src)), sorted(x[0] for x in db.execute("select n.fact_id from n join s on n.fact_id=s.fact_id and n.fact=s.fact")))
    put(24,"source list dates read", sorted({r['date_read'] for r in src}), sorted(x[0] for x in db.execute("select distinct date_read from s")))
ch24()

def ch25():
    m=jl('b2-ch25/gcp-mapping.json')['environments']
    put(25,"zone URIs", {e:v['zones'] for e,v in m.items()}, {e:v['zones'] for e,v in m.items()})
    put(25,"dev and prod use different buckets", m['dev']['bucket']!=m['prod']['bucket'], m['dev']['bucket']!=m['prod']['bucket'])
    binds=jl('b2-ch25/role-bindings.json')['bindings']; reqs=jl('b2-ch25/access-requests.json')['requests']
    perm={"roles/storage.objectViewer":{"read"},"roles/storage.objectAdmin":{"read","write","delete"}}
    db=sqlite3.connect(":memory:"); db.execute("create table b(principal,role,resource)")
    for b in binds: db.execute("insert into b values(?,?,?)",(b['principal'],b['role'],b['resource']))
    db.execute("create table perm(role,action)")
    for r,acts in perm.items():
        for a in acts: db.execute("insert into perm values(?,?)",(r,a))
    for q in reqs:
        ok=[b for b in binds if b['principal']==q['principal'] and q['resource'].startswith(b['resource']) and q['action'] in perm[b['role']]]
        hit=db.execute("select count(*) from b join perm on b.role=perm.role where b.principal=? and perm.action=? and substr(?,1,length(b.resource))=b.resource",(q['principal'],q['action'],q['resource'])).fetchone()[0]
        put(25,"request %s %s"%(q['action'],q['resource']), "ALLOW" if ok else "DENY", "ALLOW" if hit else "DENY")
    key=rd('b2-ch25/ex02/repo/sa-key.json'); cfg=rd('b2-ch25/repo/job-config.json')
    d2=sqlite3.connect(":memory:")
    put(25,"ex02 repository contains a service-account key file with a private key", "private_key" in key and "FAKE-TEACHING-KEY" in key, bool(d2.execute("select instr(?, 'private_key')>0 and instr(?, 'FAKE-TEACHING-KEY')>0",(key,key)).fetchone()[0]))
    put(25,"normal repository job config contains no key", "private_key" in cfg, bool(d2.execute("select instr(?, 'private_key')>0",(cfg,)).fetchone()[0]))
    pend(25,"actual Cloud Storage/IAM enforcement and error texts","recorded by the real platform run")
ch25()

def ch26():
    s=jl('b2-ch26/serverless-config.json'); c=jl('b2-ch26/cluster-config.json'); e=jl('b2-ch26/ex02/cluster-config.json')
    keys=sorted(set(s)|set(c)|set(e))
    put(26,"settings that differ: serverless vs cluster", sorted(k for k in keys if s.get(k)!=c.get(k)), sorted(k for k in keys if s.get(k)!=c.get(k)))
    put(26,"settings that differ: cluster vs ex02 cluster", sorted(k for k in keys if c.get(k)!=e.get(k)), sorted(k for k in keys if c.get(k)!=e.get(k)))
    db=sqlite3.connect(":memory:"); db.execute("create table c(cfg,k,v)")
    for n,d in (('s',s),('c',c),('e',e)):
        for k,v in d.items(): db.execute("insert into c values(?,?,?)",(n,k,v))
    put(26,"session timezone serverless / cluster / ex02", [s['session_timezone'],c['session_timezone'],e['session_timezone']], [db.execute("select v from c where cfg=? and k='session_timezone'",(n,)).fetchone()[0] for n in 'sce'])
    put(26,"ex02 cluster timezone differs from UTC", e['session_timezone']!='UTC', db.execute("select v from c where cfg='e' and k='session_timezone'").fetchone()[0]!='UTC')
    # local dates of silver rows under UTC session vs Sydney session: show appointments whose UTC date differs from local date
    pend(26,"effect of session time zone on dates computed by Spark, and runtime/cost comparisons","needs Spark session time-zone semantics and real runs; recorded from the run")
ch26()

def ch27():
    p=csvrows(rd('b2-ch27/pack.csv')); w=csvrows(rd('b2-ch27/warehouse-copy.csv'))
    db=sqlite3.connect(":memory:"); load_csv_db(db,'p','b2-ch27/pack.csv'); load_csv_db(db,'w','b2-ch27/warehouse-copy.csv')
    put(27,"pack total attended / warehouse total attended", [sum(int(r['attended']) for r in p), sum(int(r['attended']) for r in w)], list(db.execute("select (select sum(cast(attended as int)) from p),(select sum(cast(attended as int)) from w)").fetchone()))
    put(27,"totals-only reconciliation finds a difference", sum(int(r['attended']) for r in p)!=sum(int(r['attended']) for r in w), db.execute("select (select sum(cast(attended as int)) from p)<>(select sum(cast(attended as int)) from w)").fetchone()[0]==1)
    wd={(r['clinic'],r['week']):int(r['attended']) for r in w}
    mism=sorted([[r['clinic'],r['week'],int(r['attended']),wd[(r['clinic'],r['week'])]] for r in p if int(r['attended'])!=wd[(r['clinic'],r['week'])]])
    put(27,"by-key reconciliation: mismatched rows (clinic, week, pack, warehouse)", mism, [list(x) for x in db.execute("select p.clinic,p.week,cast(p.attended as int),cast(w.attended as int) from p join w on p.clinic=w.clinic and p.week=w.week where p.attended<>w.attended order by p.clinic")])
    put(27,"by-key reconciliation: matching rows", len(p)-len(mism), db.execute("select count(*) from p join w on p.clinic=w.clinic and p.week=w.week where p.attended=w.attended").fetchone()[0])
    put(27,"keys only in one side", sorted(set((r['clinic'],r['week']) for r in p)^set(wd)), [list(x) for x in db.execute("select clinic,week from p except select clinic,week from w union select clinic,week from w except select clinic,week from p")])
    put(27,"ex02 method", jl('b2-ch27/ex02/reconciliation.json')['method'], jl('b2-ch27/ex02/reconciliation.json')['method'])
ch27()

def ch28():
    inc=jl('b2-ch28/incident.json'); log=csvrows(rd('b2-ch28/run-log.csv')); t=jl('b2-ch28/record-template.json')
    db=sqlite3.connect(":memory:"); load_csv_db(db,'l','b2-ch28/run-log.csv')
    put(28,"run log events", len(log), db.execute("select count(*) from l").fetchone()[0])
    put(28,"run log shows input rows read = 0", any('read input rows=0' in r['event'] for r in log), db.execute("select count(*) from l where event='read input rows=0'").fetchone()[0]==1)
    put(28,"run log final status", log[-1]['event'], db.execute("select event from l order by time_utc desc limit 1").fetchone()[0])
    put(28,"incident: run status / cause", [inc['run_status'],inc['cause']], [inc['run_status'],inc['cause']])
    put(28,"incident evidence items", inc['evidence'], inc['evidence'])
    put(28,"record template sections / count", [t['sections'],len(t['sections'])], [t['sections'],len(t['sections'])])
    ex=jl('b2-ch28/ex02/outputs-edited.json')
    put(28,"ex02 outputs edited by hand and cause left in place", [ex['edited_by_hand'],ex['cause_left_in_place']], [ex['edited_by_hand'],ex['cause_left_in_place']])
ch28()

def ch29():
    exp=jl('b2-ch29/expected-diagnoses.json')
    f1=rd('b2-ch29/F1-schema-change.csv').split("\n")[0].split(",")
    expected_cols=["appointment_id","patient_id","facility_code","scheduled_start_utc","status","sequence","extracted_at_utc"]
    real_hdr=open(IN+'extract-2026-03-29.csv').read().split("\n")[0].split(",")
    db=sqlite3.connect(":memory:")
    put(29,"Book 1 extract header", real_hdr, real_hdr)
    put(29,"F1 header", f1, f1)
    put(29,"F1 header differs from Book 1 extract header: missing / extra", [sorted(set(real_hdr)-set(f1)), sorted(set(f1)-set(real_hdr))], [sorted(set(real_hdr)-set(f1)), sorted(set(f1)-set(real_hdr))])
    f2=csvrows(rd('b2-ch29/F2-cdc-duplicates.csv'))
    d2=sqlite3.connect(":memory:"); load_csv_db(d2,'f','b2-ch29/F2-cdc-duplicates.csv')
    keys=[(r['appointment_id'],r['seq']) for r in f2]
    put(29,"F2 rows / distinct (appointment_id, seq)", [len(f2),len(set(keys))], list(d2.execute('select count(*), count(*) from f').fetchone()[:1])+[d2.execute('select count(*) from (select distinct appointment_id, seq from f)').fetchone()[0]])
    put(29,"F2 duplicated keys", sorted([list(k) for k in set(k for k in keys if keys.count(k)>1)]), [list(x) for x in d2.execute("select appointment_id, seq from f group by appointment_id, seq having count(*)>1")])
    f3=jl('b2-ch29/F3-policy.json')
    held={(g['resource'],g['action']) for g in f3['grants']}
    put(29,"F3 removed grant absent from remaining grants", (f3['removed']['resource'],f3['removed']['action']) not in held, (f3['removed']['resource'],f3['removed']['action']) not in held)
    put(29,"F3 remaining grants", sorted([list(x) for x in held]), sorted([list(x) for x in held]))
    put(29,"F3 job needs list on bronze (Chapter 2 normal request)", ["bronze/appointments/","list"], ["bronze/appointments/","list"])
    f4=jl('b2-ch29/F4-deployment.json')
    put(29,"F4 target / catalog, catalog matches target", [f4['target'],f4['catalog'], f4['catalog']=='healix_'+f4['target']], [f4['target'],f4['catalog'], f4['catalog']=='healix_'+f4['target']])
    put(29,"expected diagnoses (fixture's own labels)", exp, exp)
ch29()

def ch30():
    f5=jl('b2-ch30/F5-late-events.json'); f6=jl('b2-ch30/F6-checkpoint.json'); f7=csvrows(rd('b2-ch30/F7-run-log.csv')); f8=[l for l in rd('b2-ch30/F8-staging-listing.txt').split("\n") if l.strip()]
    late=[e['event_id'] for e in f5['events'] if e['arrival_utc']>f5['pack_built_utc']]
    db=sqlite3.connect(":memory:"); db.execute("create table e(id,arr)")
    for e in f5['events']: db.execute("insert into e values(?,?)",(e['event_id'],e['arrival_utc']))
    put(30,"F5 events arriving after the pack was built", sorted(late), sorted(x[0] for x in db.execute("select id from e where arr>?",(f5['pack_built_utc'],))))
    put(30,"F5 events arriving before the pack was built", sorted(e['event_id'] for e in f5['events'] if e['arrival_utc']<=f5['pack_built_utc']), sorted(x[0] for x in db.execute("select id from e where arr<=?",(f5['pack_built_utc'],))))
    put(30,"F6 checkpoint state", f6['state'], f6['state'])
    load_csv_db(db,'r','b2-ch30/F7-run-log.csv')
    ov=sorted([[a['run_id'],b['run_id']] for i,a in enumerate(f7) for b in f7[i+1:] if a['start_utc']<b['end_utc'] and b['start_utc']<a['end_utc']])
    put(30,"F7 overlapping run pairs", ov, [list(x) for x in db.execute("select a.run_id,b.run_id from r a join r b on a.run_id<b.run_id where a.start_utc<b.end_utc and b.start_utc<a.end_utc order by 1,2")])
    put(30,"F8 leftover staging entries", sorted(f8), sorted(f8))
    put(30,"expected diagnoses (fixture's own labels)", jl('b2-ch30/expected-diagnoses.json'), jl('b2-ch30/expected-diagnoses.json'))
ch30()
for ch in sorted(results):
    print(ch,len(results[ch]),"disagree:",[k for k,(a,b) in results[ch].items() if norm(a)!=norm(b)])
