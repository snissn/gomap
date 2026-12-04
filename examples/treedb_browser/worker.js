// Load the filesystem before Go's syscall/js package reads globalThis.fs.
importScripts("./opfs.js");
let started;
let selectedStore;
let terminalError;
let rejectActive;
let chain = Promise.resolve();

async function start(store) {
  const mount = await installOPFS(store);
  try {
    let rejectStartup;
    const ready = new Promise((resolve, reject) => {
      globalThis.treedbReady = resolve;
      rejectStartup = reject;
    });
    importScripts("./wasm_exec.js");
    const go = new Go();
    const {instance} = await WebAssembly.instantiateStreaming(fetch("./treedb.wasm"), go.importObject);
    const exit = error => {
      terminalError = error;
      rejectStartup(error);
      rejectActive?.(error);
      mount.release().catch(error => console.error("TreeDB mount release:", error));
    };
    go.run(instance).then(() => exit(new Error("TreeDB Go runtime exited")), exit);
    await ready;
  } catch (error) {
    await mount.release();
    throw error;
  }
}

self.onmessage = e => {
  if (!e.data || typeof e.data !== "object") return;
  const {id, store, ...req} = e.data;
  chain = chain.then(async () => {
    try {
      if (!started) {
        if (req.op !== "open") throw new Error("open the TreeDB store first");
        selectedStore = store;
        started = start(store);
      }
      if (store !== selectedStore) throw new Error("worker is mounted to a different TreeDB store");
      await started;
      if (terminalError) throw terminalError;
      const value = await new Promise((resolve, reject) => {
        rejectActive = reject;
        if (!treedbRequest(req, (err, value) => err === null ? resolve(value) : reject(new Error(err)))) {
          reject(new Error("TreeDB worker queue is busy"));
        }
      });
      postMessage({id, value});
    } catch (err) {
      postMessage({id, error: String(err)});
    } finally {
      rejectActive = null;
    }
  });
};
