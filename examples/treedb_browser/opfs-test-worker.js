importScripts("/opfs.js");
const assert=(x,m)=>{if(!x)throw Error(m)};
const call=(name,...args)=>new Promise((resolve,reject)=>fs[name](...args,(error,result)=>error?reject(error):resolve(result)));
const err=async(code,f)=>{try{await f();}catch(e){assert(e.code===code,"wrong errno "+e.code+" expected "+code);return}throw Error("expected "+code)};
const names=[1,2,3,4,5,6,7,8];
async function contents(fd){
  const buffer=new Uint8Array(8);
  assert(await call("read",fd,buffer,0,buffer.length,0)===8, "short");
  return [...buffer].join(",");
}
onmessage=async(e)=>{try{
  const stage=e.data.stage, name=e.data.name;
  if(stage==="damage"){
    const root=await navigator.storage.getDirectory();
    const area=await root.getDirectoryHandle("gomap-treedb-opfs-v1");
    const store=await area.getDirectoryHandle(name);
    const log=await store.getFileHandle("namespace.v1");
    const io=await log.createSyncAccessHandle();
    const prior=io.getSize();
    io.write(new Uint8Array([10,0,0,0,245,255,255,255,91]),{at:prior});
    io.flush();
    io.close();
    postMessage({stage,prior});return;
  }
  const mount=await installOPFS(name);
  const c=fs.constants;
  if(stage==="seed"){
    assert(fs.treedbOPFS===1,"marker");
    await call("mkdir","/db",0o700);
    const dir=await call("open","/db",c.O_DIRECTORY,0);
    const old=await call("open","/__treedb_fd/"+dir+"/old",c.O_RDWR|c.O_CREAT|c.O_EXCL,0o600);
    assert(fs.treedbLock(old)==="","lock");
    await call("write",old,new Uint8Array(names),0,8,0);
    await call("fsync",old);
    await call("link","/__treedb_fd/"+old,"/db/link");
    await err("EEXIST",()=>call("link","/__treedb_fd/"+old,"/db/link"));
    await call("rename","/db/old","/db/new");
    await err("ENOENT",()=>call("stat","/db/old"));
    const dup=await call("open","/__treedb_fd/"+old,0,0);
    const fstat=await call("fstat",dup);
    assert(fstat.ino===(await call("stat","/db/new")).ino&&fstat.nlink===2,"inode");
    assert(fs.treedbLock(dup)==="EBUSY","same-worker inode lock");
    assert(await contents(dup)===names.join(","),"dup data");
    await call("unlink","/db/new");
    assert(await contents(dup)===names.join(","),"unlink one name");
    assert((await call("fstat",dup)).nlink===1,"remaining link");
    await call("fsync",dir);
    postMessage({stage,fd:old,linked:fstat.nlink,dev:fstat.dev});return; // no close or release: forced Worker termination
  }
  if (stage === "quota") {
    const proto = FileSystemSyncAccessHandle.prototype;
    const original = proto.write;
    proto.write = () => { throw new DOMException("injected quota", "QuotaExceededError"); };
    try { await err("ENOSPC", () => call("mkdir", "/quota", 0o700)); }
    finally { proto.write = original; }
    await err("EIO", () => call("stat", "/db"));
    await mount.release();
    postMessage({stage, returned: "ENOSPC"});
    return;
  }
  if (stage === "flush") {
    const proto = FileSystemSyncAccessHandle.prototype;
    const original = proto.flush;
    proto.flush = () => { throw new DOMException("injected flush failure", "AbortError"); };
    try { await err("EIO", () => call("mkdir", "/uncertain", 0o700)); }
    finally { proto.flush = original; }
    await err("EIO", () => call("stat", "/db"));
    await mount.release();
    postMessage({stage, returned: "EIO"});
    return;
  }
  if (stage === "check-faults") {
    await err("ENOENT", () => call("stat", "/quota"));
    const rootNames = await call("readdir", "/");
    assert(rootNames.join(",") === "db" || rootNames.join(",") === "db,uncertain", "partial namespace " + rootNames);
    assert((await call("readdir", "/db")).join(",") === "link", "original file lost");
    await mount.release();
    postMessage({stage, roots: rootNames});
    return;
  }
  if(stage==="read"){
    const entries=await call("readdir","/db");
    assert(entries.join(",")==="link","namespace recover "+entries);
    const fd=await call("open","/db/link",0,0);
    assert(await contents(fd)===names.join(","),"persisted data");
    const {dev}=await call("fstat",fd);
    await call("close",fd);
    await mount.release();
    postMessage({stage,dev});return;
  }
  postMessage({stage});
}catch(error){postMessage({stage:e.data.stage,error:error.message,code:error.code,stack:error.stack})}};
