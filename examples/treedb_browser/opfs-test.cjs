const assert=require("node:assert/strict"),{chromium}=require("playwright"),fs=require("node:fs"),http=require("node:http");
const server=http.createServer((req,res)=>{
  if(req.url==="/"){res.setHeader("Content-Type","text/html");res.end("<html><title>OPFS test</title></html>");return;}
  const f={"/opfs.js":"opfs.js","/worker.js":"opfs-test-worker.js"}[req.url];
  if(!f){res.statusCode=404;res.end();return;}
  res.setHeader("Content-Type","text/javascript");
  res.end(fs.readFileSync(require("node:path").resolve(__dirname,f)));
});
(async()=>{
await new Promise(resolve=>server.listen(0,"127.0.0.1",resolve));
const browser=await chromium.launch({executablePath:process.argv[2],headless:true});
try{
let page=await browser.newPage();
await page.goto("http://127.0.0.1:"+server.address().port);
const results=await page.evaluate(async()=>{
 const stages=[], name="smoke-"+crypto.randomUUID();
 async function run(stage,hold=false){
  const w=new Worker("/worker.js");
  const ret=await new Promise((resolve,reject)=>{w.onmessage=e=>resolve(e.data);w.onerror=e=>reject(new Error(e.message));w.postMessage({stage,name})});
  stages.push(ret);
  if(!hold)w.terminate();
  return w;
 }
 const seed=await run("seed",true);
 await run("busy");
 seed.terminate();
 // Browser lock and handles are released on Worker termination. Give the
 // Worker task runner a turn before injecting/reopening the same mount.
 await new Promise(r=>setTimeout(r,75));
 await run("damage");
 await run("read");
 await run("quota");
 await run("flush");
 await run("check-faults");
 return stages;
});
console.log(browser.version(),JSON.stringify(results));
assert(!results[0].error&&results[1].code==="EBUSY"&&!results[2].error&&!results[3].error&&results[0].dev===results[3].dev,JSON.stringify(results));
assert(results.slice(4).length === 3 && results.slice(4).every(r=>!r.error),JSON.stringify(results));
}finally{await browser.close();server.close();}
})().catch(e=>{console.error(e);server.close();process.exitCode=1;});
