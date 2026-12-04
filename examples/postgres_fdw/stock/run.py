import os, subprocess, secrets,sys,tempfile
from pathlib import Path
here=Path(__file__).resolve().parents[1];env=dict(os.environ,FDWIPC_SECRET=secrets.token_hex(32))
with tempfile.TemporaryDirectory(prefix='stock-native-',dir=here) as tmp:
 p=subprocess.Popen([here/'stock-server',tmp],env=env,stdout=subprocess.PIPE,stderr=sys.stderr)
 try:
  address=p.stdout.readline().strip().decode();assert address.startswith('127.0.0.1:'),address
  subprocess.run([here/'stock-probe',address.split(':')[1]],env=env,check=True,timeout=60)
  assert p.wait(timeout=10)==0
 finally:
  if p.poll() is None:p.terminate();p.wait()
