#!/usr/bin/env python3
"""Run all three actual engines; uses fresh temporary databases on the volume specified."""
import tempfile,subprocess,time,os,sys,csv,pathlib,collections,statistics as st
from pathlib import Path
P=Path(__file__).resolve().parent; os.chdir(P)
root=Path(sys.argv[1] if len(sys.argv)>1 else ".").resolve(); root.mkdir(parents=True,exist_ok=True)
def cmd(args,env=None):
 start=time.monotonic_ns();r=subprocess.run([str(x) for x in args],check=True,capture_output=True,text=True,env=dict(os.environ, GOMAXPROCS='4',**(env or {})));return r.stdout.strip(),time.monotonic_ns()-start
def csum(n):
 return sum(((i*17+(i>>8))&255)+((i*17+127*13+(i>>8))&255) for i in range(16384))*(n//16384)
with tempfile.TemporaryDirectory(prefix="treedb-interop-",dir=root) as tmp,open("results.csv","w",newline="") as f:
 w=csv.writer(f);w.writerow(["path","op","width","keys","rep","ns","ns_per_key","process_wall_ms","checksum","go_bytes_per_key","go_allocs_per_key"]);f.flush()
 lanes=["go","rust","wasm"];paths={}
 for lane in lanes:
  for workload in ["read","update1","update64"]:
   p=Path(tmp)/(lane+workload);cmd(["bin/direct",p,"seed"]);cmd(["bin/direct",p,"verify"]);paths[lane,workload]=p
 for rep in range(1 if "--smoke" in sys.argv else 6):
  # Rotate lane order to balance shared-host and filesystem conditions.
  for op,b,n in [(0,1,524288),(0,64,524288),(1,1,1024),(1,64,1024)]:
   if "--smoke" in sys.argv: n=16384 if op==0 else 64
   for lane in lanes[rep%3:]+lanes[:rep%3]:
    path=paths[lane,("update"+str(b))if op else "read"]; rev=1+rep%2
    args=[{"go":"bin/direct","rust":"bin/rust","wasm":"bin/wasmhost"}[lane],path,"run",op,b,n];args+=["bin/guest.wasm"] if lane=="wasm" else []
    out,wall=cmd(args,{"REV":str(rev)});ns,c,bytes_allocated,objects_allocated=map(int,out.split(","))
    assert c==(0 if op else csum(n)),(args,c)
    if op:cmd(["bin/direct",path,"verify-change",n,rev])
    w.writerow([lane,"sync_update" if op else "warm_get",b,n,rep+1,ns,ns/n,wall/1e6,c,bytes_allocated/n,objects_allocated/n]);f.flush()
    print(lane,op,b,rep+1,round(ns/n,1),flush=True)
