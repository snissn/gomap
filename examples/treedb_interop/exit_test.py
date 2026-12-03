"""Exit immediately AFTER the reported sync writes; don't call Go Close.
This exercises process disappearance, not host loss, power failure or torn writes."""
import pathlib,subprocess,tempfile,os,sys
root=pathlib.Path(sys.argv[1]).resolve()
for mode in ["rust","wasmhost"]:
 for width in [1,64]:
  with tempfile.TemporaryDirectory(dir=root) as p:
   subprocess.run(["bin/direct",p,"seed"],check=True)
   args=["bin/"+mode,p,"run","1",str(width),"64"]+(["bin/guest.wasm"] if mode=="wasmhost" else [])
   r=subprocess.run(args,env=dict(os.environ,REV="19",EXIT_WITHOUT_CLOSE="1"),capture_output=True)
   assert r.returncode==23,(r.returncode,r.stderr)
   subprocess.run(["bin/direct",p,"verify-change","64","19"],check=True)
   print(mode,width,"all 64 synced changes and 16,320 untouched records survived exit without Close")
