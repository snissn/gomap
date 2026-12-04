"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const http = require("node:http");
const path = require("node:path");
const os = require("node:os");
const {chromium} = require("playwright");

async function main() {
  const [assetDir, chrome] = process.argv.slice(2);
  assert(assetDir, "pass the directory built by build.sh");
  const allowed = {
    "/worker.js": "text/javascript",
    "/opfs.js": "text/javascript",
    "/wasm_exec.js": "text/javascript",
    "/treedb.wasm": "application/wasm",
  };
  const requests = [];
  const server = http.createServer((req, res) => {
    requests.push(req.url);
    if (req.method !== "GET") { res.writeHead(405).end(); return; }
    if (req.url === "/") {
      res.writeHead(200, {"Content-Type": "text/html"}).end("<!doctype html><title>TreeDB worker test</title>");
      return;
    }
    if (!allowed[req.url]) { res.writeHead(404).end(); return; }
    res.writeHead(200, {"Content-Type": allowed[req.url]});
    fs.createReadStream(path.join(assetDir, req.url.slice(1))).pipe(res);
  });
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const profileDir = fs.mkdtempSync(path.join(os.tmpdir(), "treedb-browser-profile-"));
  let context;
  const launch = () => chromium.launchPersistentContext(profileDir, {executablePath: chrome || undefined, headless: true});
  const pageURL = "http://127.0.0.1:" + server.address().port;
  try {
    context = await launch();
    const page = await context.newPage();
    page.on("console", m => { if (m.type() === "error" || process.env.VERBOSE === "1") console.error(m.text()); });
    page.on("pageerror", err => console.error("page error", err));
    await page.goto(pageURL);
    const result = await page.evaluate(async ({n, repeats, valueBytes}) => {
      const text = s => new TextEncoder().encode(s);
      function equal(a, b) {
        if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error("unexpected result: " + JSON.stringify({a, b}));
      }
      function worker(store) {
        const w = new Worker("/worker.js");
        let id = 0;
        return {
          stop: () => w.terminate(),
          call(op, fields = {}) {
            return new Promise((resolve, reject) => {
              const reqId = ++id;
              const timeout = setTimeout(() => fail(new Error(op + " timed out")), 45000);
              const cleanup = () => {
                clearTimeout(timeout);
                w.removeEventListener("message", listener);
                w.removeEventListener("error", fail);
              };
              function fail(e) { cleanup(); reject(e instanceof Error ? e : new Error(e.message)); }
              function listener(e) {
                if (e.data.id !== reqId) return;
                cleanup();
                if (e.data.error) reject(new Error(e.data.error));
                else resolve(e.data.value);
              }
              w.addEventListener("message", listener);
              w.addEventListener("error", fail);
              w.postMessage({id: reqId, store, op, ...fields});
            });
          }
        };
      }
      const store = "engine-" + crypto.randomUUID();
      const w = worker(store);
      const profile = await w.call("open");
      const competing = worker(store);
      let busy = false;
      try { await competing.call("open"); }
      catch (e) { busy = /already has an owner/.test(e.message); }
      finally { competing.stop(); }
      if (!busy) throw new Error("second worker opened the same store");

      let acknowledged = 0;
      const large = Uint8Array.from({length: 5201}, (_, n) => (n * 37 + 19) & 255);
      const data = [["a", text("original")], ["b", text("remove")], ["c", large], ["d", new Uint8Array(0)]];
      for (const [key, value] of data) {
        await w.call("set", {key: text(key), value}); acknowledged++;
      }
      await w.call("set", {key: text("a"), value: text("updated")}); acknowledged++;
      await w.call("delete", {key: text("b")}); acknowledged++;
      equal(await w.call("get", {key: text("a")}), text("updated"));
      equal(await w.call("get", {key: text("dedicated-miss")}), null);
      const batch = Array.from({length: 64}, (_, i) => ({
        key: text("batch-" + String(i).padStart(2, "0")),
        value: new Uint8Array([i, i ^ 0xfa]),
      }));
      await w.call("batch", {entries: batch}); acknowledged++;

      // Deliberately leave the DB open and its running Go runtime unclosed.
      // All expected writes are externally recorded by resolved Worker replies.
      w.stop();
      let r, restartError;
      for (let i = 0; i < 8; i++) {
        r = worker(store);
        try { await r.call("open"); restartError = null; break; }
        catch (e) {
          r.stop();
          if (!/already has an owner/.test(e.message)) throw e;
          restartError = e;
          await new Promise(resolve => setTimeout(resolve, 25 * (i + 1)));
        }
      }
      if (restartError) throw restartError;
      equal(await r.call("get", {key: text("a")}), text("updated"));
      equal(await r.call("get", {key: text("b")}), null);
      equal(await r.call("get", {key: text("c")}), large);
      equal(await r.call("get", {key: text("d")}), new Uint8Array(0));
      const range = await r.call("scan", {lo: text("a"), hi: text("z")});
      equal(range, [[text("a"), text("updated")], ...batch.map(e => [e.key, e.value]), [text("c"), large], [text("d"), new Uint8Array(0)]]);
      await r.call("checkpoint");
      await r.call("close");
      await r.call("open");
      equal(await r.call("get", {key: text("c")}), large);
      await r.call("close");
      r.stop();
      const root = await (await navigator.storage.getDirectory()).getDirectoryHandle("gomap-treedb-opfs-v1");
      const files = [];
      for await (const name of (await root.getDirectoryHandle(store)).keys()) files.push(name);
      if (!files.includes("namespace.v1") || files.length < 2) throw new Error("missing real OPFS files");

      const benchmarks = [];
      for (let i = 0; i < repeats; i++) {
        const b = worker("bench-" + crypto.randomUUID());
        try {
          await b.call("open");
          benchmarks.push(JSON.parse(await b.call("bench", {n, valueBytes})));
          await b.call("close");
        } finally { b.stop(); }
      }
      return {profile, store, acknowledged, opposingWorkerRejected: busy, abruptWorkerRecovery: true,
        checkpointAndCleanReopen: true, acknowledgedBatchEntries: batch.length, rows: range.length, opfsFileCount: files.length, benchmarks};
    }, {n: Number(process.env.N || 4096), valueBytes: Number(process.env.VALUE_BYTES || 128),
      repeats: Number(process.env.REPEATS || 0)});
    const chromiumVersion = /(?:HeadlessChrome|Chrome)\/([^ ]+)/.exec(await page.evaluate(() => navigator.userAgent))?.[1];
    await context.close();
    context = await launch();
    const restarted = await context.newPage();
    await restarted.goto(pageURL);
    const persisted = await restarted.evaluate(async store => {
      const worker = new Worker("/worker.js");
      const call = (id, op, args) => new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(op + " timed out")), 45000);
        worker.onmessage = e => {
          if (e.data.id !== id) return;
          clearTimeout(timer);
          if (e.data.error) reject(new Error(e.data.error));
          else resolve(e.data.value);
        };
        worker.onerror = e => { clearTimeout(timer); reject(new Error(e.message)); };
        worker.postMessage({store, id, op, ...args});
      });
      try {
        await call(1, "open");
        const got = await call(2, "get", {key: new TextEncoder().encode("c")});
        await call(3, "close");
        return got?.length === 5201 && got.every((v, n) => v === ((n * 37 + 19) & 255));
      } finally { worker.terminate(); }
    }, result.store);
    assert(persisted, "bytes did not survive a new Chromium process using the same browser profile");
    assert(requests.every(r => r === "/" || r === "/favicon.ico" || allowed[r]), "unexpected request");
    delete result.store;
    console.log(JSON.stringify({chromium: chromiumVersion, ...result, freshChromiumProcessReopen: persisted, requests: requests.length}));
  } finally {
    if (context) await context.close();
    server.close();
    fs.rmSync(profileDir, {recursive: true, force: true});
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
