import sys,os,time,json,tempfile,traceback,signal,subprocess,random,statistics,ctypes as C,struct,threading,concurrent.futures as cf,secrets,math,socket,shutil,argparse
from pathlib import Path
base=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(base/'upstream'/'examples'/'postgres_fdw'/'tests'))
from support import Cluster,create_tables,PGError
from bench_compare import Binary,I64
from types import SimpleNamespace
def quant(a,q):return round(sorted(a)[min(len(a)-1,math.ceil(len(a)*q)-1)]/1e3,1)
def emit(**obj):
 print(json.dumps(obj),flush=True)
class Owner:
 def __init__(self,area,network,output):self.area=Path(area);self.network=network;self.output=output;self.addr=(str(self.area/'socket') if network=='unix' else '127.0.0.1:0');self.logs=open(output/'owner.log','ab',0);self.proc=None
 def start(self):
  # Only remove a leftover Unix socket inside this run's private directory after
  # our own previously launched child is proven dead (SIGKILL leaves its path).
  if self.network=='unix' and self.proc is not None and self.proc.poll() is not None:
   stale=self.area/'socket'
   if stale.is_socket() and self.addr==str(stale): stale.unlink()
  self.proc=subprocess.Popen([str(base/'owner'),'-network',self.network,'-addr',self.addr,'-dir',str(self.area/'db'),'-drop-ack-file',str(self.area/'drop-ack')],stdout=subprocess.PIPE,stderr=self.logs)
  self.addr=self.proc.stdout.readline().decode().strip();assert self.addr,(self.proc.poll(),'owner startup',self.output);os.environ['FDWIPC_ADDR']=self.addr if self.network=='unix' else self.addr.split(':')[1]
 def stop(self,kill=False):
  if self.proc and self.proc.poll() is None:
   self.proc.send_signal(signal.SIGKILL if kill else signal.SIGTERM);self.proc.wait(timeout=55)
def blob(i):return I64.pack(i)+b'a'*120
schema='id bigint NOT NULL, bucket bigint NOT NULL, payload bytea NOT NULL'
def controls(c,table,id):
 q="select id,bucket,payload from "+table+" where id=$1"
 return c.query(q,id)[2]
def expecterr(fn):
 try:fn()
 except PGError as e:return str(e).splitlines()[0]
 raise RuntimeError('expected error')
def correctness(cluster,owner):
 with cluster.connection() as a,cluster.connection() as b:
  a.query("BEGIN");a.query("insert into ipc_t values(-1,8,'abc')");assert a.scalar('select bucket from ipc_t where id=-1')==b'8';assert not controls(b,'ipc_t',-1);a.query('ROLLBACK');assert not controls(b,'ipc_t',-1)
  a.query("insert into ipc_t values(-1,8,'abc')");a.query('BEGIN');assert a.scalar('select bucket from ipc_t where id=-1')==b'8';b.query("update ipc_t set bucket=9 where id=-1");assert a.scalar('select bucket from ipc_t where id=-1')==b'8';a.query("update ipc_t set bucket=10 where id=-1");err=expecterr(lambda:a.query('COMMIT'));assert b.scalar('select bucket from ipc_t where id=-1')==b'9';assert b.scalar("select count(*) from ipc_t where bucket=10")==b'0';a.query('BEGIN');a.query("insert into ipc_t values(-2,9,'def')");assert a.scalar('select count(*) from ipc_t where bucket=9')==b'2';a.query('ROLLBACK');assert b.scalar('select count(*) from ipc_t where bucket=9')==b'1'
  b.query("BEGIN");b.query("insert into ipc_t values(-2,9,'test')");b.query("insert into heap_t values(-2,9,'test')");cross=expecterr(lambda:b.query('COMMIT'));assert not controls(b,'heap_t',-2) and not controls(b,'ipc_t',-2)
  b.query('DELETE FROM ipc_t WHERE id=-1')
 emit(check='rollback, RYW, pinned cut, write conflict, secondary, mixed-heap rejection',ok=True,conflict=err,mixed=cross)
def seed(c,t,rows,out):
 wire=Binary(c);a=time.monotonic();span=a;progress=[];n=0
 for start in range(0,rows,2000):
  ids=range(start,min(start+2000,rows));wire.copy(t,ids,128,blob);n+=len(ids)
  if (start//2000+1)%10==0 or start+2000>=rows:
   now=time.monotonic();progress.append([start+len(ids),round(n/(now-span))]);span=now;n=0
 emit(op='COPY',table=t,rows=rows,per_commit=2000,rows_s=round(rows/(time.monotonic()-a)),growth=progress)
 assert c.scalar('select count(*) from '+t)==str(rows).encode()
def prep(w,name,sql,n):
 r=w.pq.PQprepare(w.conn.raw,name.encode(),sql.encode(),n,(C.c_uint*n)(*([20]*n)))
 try:w.check(r,1)
 finally:w.pq.PQclear(r)
def qplan(t,op):
 if t=='sql_echo':return "select $1::bigint, $1::bigint % 128, decode(repeat('61',128),'hex')",1
 if op in ['point','hot']:return f'select id,bucket,payload from {t} where id=$1',1
 if op=='update':return f'update {t} set payload=payload where id=$1',1
 if op.startswith('range'):return f'select id,bucket,payload from {t} where id>=$1 and id<$2 order by id',2
 if op=='secondary':return f'select id,bucket,payload from {t} where bucket=$1 and id>=$2 and id<$3 order by id',3
def cell(cluster,t,op,clients,rows,n,rep):
 if n<1:return
 barrier=threading.Barrier(clients);timer=[];allns=[];failed=0;ready=threading.Barrier(clients)
 def lane(i,rd=None,wr=None):
  nonlocal failed
  with cluster.connection() as c:
   w=Binary(c);sql,arity=qplan(t,op);prep(w,'q',sql,arity)
   rng=random.Random(23+17*i+71*rep);ns=[];roll=0
   # Warm the *same prepared query* and open native owner before timed samples.
   for j in range(12):
    kk=(j*31+i)%max(1,rows-300); bind=[kk] if arity==1 else [kk,kk+(128 if op=="range128" else 8)] if arity==2 else [kk%128,kk,kk+256]
    rr,_=w.timed_execute('q',tuple(I64.pack(x) for x in bind))
    try:w.check(rr,1 if op=='update' else 2)
    finally:w.pq.PQclear(rr)
   if wr is not None:
    os.write(wr,b'R');assert os.read(rd,1)==b'G'
   a=time.monotonic()
   for j in range(n):
    k=rng.randrange(max(1,(rows-257)//clients))*clients+i if op=='update' else rng.randrange(min(rows-257,32) if op=='hot' else rows-257)
    width=128 if op=='range128' else 8
    args=[k] if arity==1 else [k,k+width] if arity==2 else [k%128,k,k+256]
    r,d=w.timed_execute('q',tuple(I64.pack(x) for x in args))
    try:
     w.check(r,1 if op=='update' else 2)
     if op!='update':
      nr=w.pq.PQntuples(r);want=1 if arity==1 else width if arity==2 else 2
      assert nr==want,(t,op,k,nr,want)
      if not j%32:
       for x in (0,nr-1):
        v=k+(x if arity==2 else x*128 if arity==3 else 0)
        assert I64.unpack(w.bytes_at(r,x,0))[0]==v and I64.unpack(w.bytes_at(r,x,1))[0]==v%128
        assert w.bytes_at(r,x,2)==(b'a'*128 if t in ['sql_echo','ipc_echo'] else blob(v))
     else:assert w.pq.PQcmdTuples(r)==b'1'
    finally:w.pq.PQclear(r)
    ns.append(d)
   end=time.monotonic();return a,end,ns
 if clients==1:ret=[lane(0)]
 else:
  # Separate driver processes: no shared Python GIL. Synchronize after connection/prepare/warm-up.
  pipes=[]
  for i in range(clients):
   startR,startW=os.pipe();resultR,resultW=os.pipe();pid=os.fork()
   if pid==0:
    try:
     os.close(startW);os.close(resultR)
     for pp,sw,rr in pipes:os.close(sw);os.close(rr)
     value=lane(i,startR,resultW)
     with os.fdopen(resultW,'wb',0) as hh:hh.write(json.dumps(value).encode())
     os._exit(0)
    except BaseException:
     try:os.write(resultW,traceback.format_exc().encode())
     finally:os._exit(1)
   os.close(startR);os.close(resultW);pipes.append((pid,startW,resultR))
  for pid,sw,rr in pipes:assert os.read(rr,1)==b'R',(pid,'failed before ready')
  for _,sw,_ in pipes:os.write(sw,b'G');os.close(sw)
  ret=[]
  for pid,_,rr in pipes:
   with os.fdopen(rr,'rb',0) as hh:payload=hh.read()
   _,status=os.waitpid(pid,0);assert status==0,(pid,payload);ret.append(json.loads(payload))
 ns=[v for _,_,times in ret for v in times];emit(op=op,table=t,clients=clients,rep=rep,n=len(ns),qps=round(len(ns)/(max(x[1] for x in ret)-min(x[0] for x in ret))),p50_us=quant(ns,.5),p95_us=quant(ns,.95),p99_us=quant(ns,.99))
def crash(cluster,owner,output):
 oracle=[]; path=output/'crash-oracle.jsonl'
 with open(path,'w') as f:
  for i in range(4):
   k=-100-i*10
   with cluster.connection() as c:
    c.query("BEGIN");c.query("INSERT INTO ipc_t values($1,127,'alive')",k);c.query("COMMIT");oracle.append(k);f.write(json.dumps(dict(ack=k))+'\n');f.flush();os.fsync(f.fileno())
    c.query("BEGIN");c.query("INSERT INTO ipc_t values($1,127,'absent')",k-1)
    if i%2==0:
     owner.stop(True);owner.start();expecterr(lambda:c.query("select count(*) from ipc_t"));c.query('ROLLBACK')
    else:
     pid=int(c.scalar('select pg_backend_pid()'));pos=cluster.log.stat().st_size;os.kill(pid,signal.SIGKILL);cluster.recovery(pid,pos)
   with cluster.connection() as c:
    for ack in oracle: assert len(controls(c,'ipc_t',ack))==1 and not controls(c,'ipc_t',ack-1)
 emit(check='4 attributed process kills, fsynced ack oracle, uncommitted writes absent',ok=True)
def probe(cluster):
 with cluster.connection() as c:
  for r in range(3):
   for trips in ([1,3] if r%2==0 else [3,1]):
    result=json.loads(c.scalar('SELECT treedb_ipc_probe(1000,%d)'%trips));emit(op='C-frame-calibration',rep=r,**result)
def edge(cluster,own,output):
 with cluster.connection() as a,cluster.connection() as b:
  a.query("INSERT INTO ipc_t VALUES(-5,19,convert_to(repeat('x',8000),'UTF8'))")
  # Literal PK lookup + plain columns; covers the same autocommit fast path, including overflow reuse.
  got=controls(a,'ipc_t',-5);assert len(got)==1 and got[0][2]==b'\\x'+b'78'*8000
  a.query('DELETE FROM ipc_t WHERE id=-5')
  a.query("INSERT INTO ipc_t VALUES(-55,1,'c')");a.query("BEGIN");a.query("UPDATE ipc_t SET bucket=42 WHERE id=-55")
  (own.area/'drop-ack').touch();msg=expecterr(lambda:a.query('COMMIT'));assert 'connection lost' in msg and 'unknown' in msg
  assert b.scalar('select count(*) from ipc_t where id=-55 and bucket=42')==b'1'
  own.stop(True);own.start()
  # An existing pooled transport cannot silently reconnect across loss. Start a fresh SQL session.
  with cluster.connection() as fresh:assert fresh.scalar('select bucket from ipc_t where id=-55')==b'42'
  emit(check='explicit durable commit with deliberately lost acknowledgement',ok=True,reply=msg)
 with cluster.connection() as a,cluster.connection() as b:
  a.query('BEGIN');a.query("INSERT INTO ipc_t VALUES(-56,1,'cancelled')");pid=int(a.scalar('select pg_backend_pid()'));os.kill(own.proc.pid,signal.SIGSTOP)
  try:
   assert a.pq.PQsendQuery(a.raw,b'select id,bucket,payload from ipc_t where id=-56')==1
   for i in range(200):
    if b.scalar('select state from pg_stat_activity where pid=%d'%pid)==b'active':break
    time.sleep(.005)
   assert b.scalar('select pg_cancel_backend(%d)'%pid)==b't'
   err=[]
   while rr:=a.pq.PQgetResult(a.raw):
    err.append((a.pq.PQresultErrorMessage(rr) or b'').decode());a.pq.PQclear(rr)
   assert 'canceling statement' in str(err),err
  finally:os.kill(own.proc.pid,signal.SIGCONT)
  a.query('ROLLBACK');assert not controls(a,'ipc_t',-56);a.query("INSERT INTO ipc_t VALUES(-56,2,'reusable')");assert b.scalar('select bucket from ipc_t where id=-56')==b'2'
  emit(check='in-flight cancellation discarded connection and staged insert; same backend reused',ok=True)
 with cluster.connection() as c:c.query('delete from ipc_t where id>=-56 and id<=-55')
if __name__=='__main__':
 pa=argparse.ArgumentParser();pa.add_argument('--rows',type=int,default=120000);pa.add_argument('--iterations',type=int,default=800);pa.add_argument('--reps',type=int,default=2);pa.add_argument('--network',choices=['unix','tcp'],default='unix');pa.add_argument('--output',required=True);pa.add_argument('--no-crashes',action='store_true');a=pa.parse_args()
 out=Path(a.output).resolve();out.mkdir(mode=0o700);prefix=base/'pg';args=SimpleNamespace(pg_bindir=prefix/'usr/lib/postgresql/17/bin',pg_sharedir=prefix/'usr/share/postgresql/17',work_dir=base,output=out,ownership='transaction')
 os.environ['FDWIPC_SECRET']=secrets.token_hex(32);os.environ['LIBPQ']=os.environ.get('LIBPQ','libpq.so.5')
 with tempfile.TemporaryDirectory(dir=base,prefix='owner-') as td:
  own=Owner(td,a.network,out);own.start()
  try:
   with Cluster(args,'ipc') as cluster:
    with cluster.connection() as c:
     create_tables(c,ownership='session');c.query("CREATE EXTENSION treedb_ipc");c.query("CREATE SERVER svc FOREIGN DATA WRAPPER treedb_ipc")
     for tbl,store in [('ipc_t','bench'),('ipc_echo','echo')]:c.query(f"CREATE FOREIGN TABLE {tbl} ({schema}) SERVER svc OPTIONS (store '{store}')")
    correctness(cluster,own);probe(cluster)
    for t in ['heap_t','ipc_t','foreign_t']:
     with cluster.connection() as c:seed(c,t,a.rows,out)
    for r in range(a.reps):
     for clients in [1,4]:
      for op in ['point','hot','range8','range128','secondary','update']:
       ts=['heap_t','ipc_t']+(['foreign_t'] if clients==1 else [])
       if op=='point':ts+=['sql_echo','ipc_echo']
       if r%2:ts.reverse()
       for t in ts:
        n=max(10,a.iterations//(4 if op.startswith('range') or op=='secondary' else 6 if op=='update' else 1))
        cell(cluster,t,op,clients,a.rows,n,r)
    if not a.no_crashes:crash(cluster,own,out);edge(cluster,own,out)
  finally:own.stop()
