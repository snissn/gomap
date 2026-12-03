import os,sys,tempfile,pathlib,subprocess,csv
from playwright.sync_api import sync_playwright
p=pathlib.Path(__file__).resolve().parent;os.chdir(p)
with tempfile.TemporaryDirectory(dir=sys.argv[1]) as tmp:
 subprocess.run(["bin/direct",tmp,"seed"],check=True);host=subprocess.Popen(["bin/browserhost",tmp,str(p)],stdout=subprocess.PIPE,text=True)
 try:
  addr=host.stdout.readline().strip()
  with sync_playwright() as pw:
   br=pw.chromium.launch(executable_path=sys.argv[2],headless=True);page=br.new_page();page.goto("http://"+addr);r=page.evaluate("""async()=>{return await new Promise((resolve,reject)=>{const w=new Worker('/worker.js');w.onmessage=e=>resolve(e.data);w.onerror=reject;w.postMessage(1024)})}""");assert not r.get("error"),r
   rows=r["results"];expected=sum(((i*17+(i>>8))&255)+((i*17+127*13+(i>>8))&255) for i in [(i*40503)&16383 for i in range(1024)])
   assert len(rows)==8 and all(x["checksum"]==expected for x in rows),rows
   with open("browser-results.csv","w",newline="")as f:
    w=csv.DictWriter(f,fieldnames=rows[0]);w.writeheader();w.writerows(rows)
   print("browser",br.version,rows,flush=True);br.close()
 finally:host.terminate();host.wait()
