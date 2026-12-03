// Browser worker; no blocking call on the UI thread. Wasm supplies the packed keys,
 // receives the response bytes in its linear memory, then checks every byte in Rust.
self.onmessage=async({data})=>{try{
 const w=(await WebAssembly.instantiateStreaming(fetch('/guest.wasm'),{treedb:{tdb_io(){throw Error("native import unused by browser adapter")}}})).instance.exports;w.setup(0);
 const read=async(s,b)=>{const k=w.keys_at(s), out=w.result_ptr();
 const response=await fetch('/get',{method:'POST',body:new Uint8Array(w.memory.buffer,k,8*b)});if(!response.ok)throw Error("http "+response.status);
 const bytes=new Uint8Array(await response.arrayBuffer());if(bytes.length!==b*128)throw Error("short");
 new Uint8Array(w.memory.buffer,out,bytes.length).set(bytes);const sum=w.check_rows(s,b);if(sum<0)throw Error("value mismatch");return sum};
 for(let i=0;i<256;i+=64)await read(i,64);for(let i=0;i<16;i++)await read(i,1);
 const results=[];for(let rep=0;rep<4;rep++)for(const b of (rep%2?[64,1]:[1,64])){let sum=0;const t=performance.now();for(let i=0;i<data;i+=b)sum+=await read(i,b);results.push({rep:rep+1,width:b,keys:data,ms:performance.now()-t,checksum:sum})}postMessage({results})
 }catch(e){postMessage({error:String(e)})}}
