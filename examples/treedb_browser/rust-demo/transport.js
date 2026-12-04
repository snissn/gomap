// Rust issues every operation through the treedb_worker.request Wasm import.
// This transport only marshals bytes, owns Worker lifecycle, and delivers
// one asynchronous response. No storage engine or HTTP database exists here.
const operations = ["open", "set", "get", "batch", "scan", "delete", "restart", "checkpoint", "close"];
const utf8 = new TextEncoder();
const maxBatch = 64, maxRows = 256, maxKey = 4096, maxValue = 1 << 20;
const workerLeasePrefix = "gomap-treedb-opfs-v1:";
const timeoutMS = 30_000;

function bytes(view, label, max) {
  if (!(view instanceof Uint8Array) || view.byteLength > max) throw new Error("invalid " + label);
  return view;
}
function decodePairs(data) {
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  let offset = 0;
  function takeInt() {
    if (offset + 4 > data.byteLength) throw new Error("truncated pair lengths");
    const n = view.getUint32(offset, true);
    offset += 4;
    return n;
  }
  function takeBytes(n, limit) {
    if (n > limit || offset + n > data.byteLength) throw new Error("invalid pair bytes");
    const part = data.subarray(offset, offset + n);
    offset += n;
    return part;
  }
  const count = takeInt();
  if (count > maxBatch) throw new Error("batch cap");
  const pairs = [];
  for (let i = 0; i < count; i++) {
    const keySize = takeInt(), valueSize = takeInt();
    pairs.push({key: takeBytes(keySize, maxKey), value: takeBytes(valueSize, maxValue)});
  }
  if (offset !== data.byteLength) throw new Error("extra batch bytes");
  return pairs;
}
function encodePairs(rows, cap) {
  if (!Array.isArray(rows) || rows.length > maxRows) throw new Error("invalid scan response");
  let size = 4;
  for (const row of rows) {
    if (!Array.isArray(row) || row.length !== 2) throw new Error("invalid scan row");
    const key = bytes(row[0], "scan key", maxKey), value = bytes(row[1], "scan value", maxValue);
    size += 8 + key.length + value.length;
    if (size > cap) throw new Error("scan exceeds Rust response capacity");
  }
  const data = new Uint8Array(size), view = new DataView(data.buffer);
  let offset = 0;
  function int(n) { view.setUint32(offset, n, true); offset += 4; }
  int(rows.length);
  for (const [key, value] of rows) {
    int(key.length);
    int(value.length);
    data.set(key, offset);
    offset += key.length;
    data.set(value, offset);
    offset += value.length;
  }
  return data;
}

export async function runRustDemo({
  store = "rust-client-" + crypto.randomUUID(),
  workerURL = new URL("../worker.js", import.meta.url),
  rustURL = new URL("./demo.wasm", import.meta.url),
} = {}) {
  let instance, worker, pending = false, nextID = 0;
  const trace = [];
  let finish, fail;
  const done = new Promise((resolve, reject) => {finish = resolve; fail = reject;});
  const empty = new Uint8Array(0);

  function memory(ptr, len) {
    const buffer = instance.exports.memory.buffer;
    ptr >>>= 0; len >>>= 0;
    if (ptr + len > buffer.byteLength) throw new Error("invalid Rust Wasm memory view");
    return new Uint8Array(buffer, ptr, len);
  }
  function sendToWorker(op, fields) {
    worker ||= new Worker(workerURL);
    const id = ++nextID;
    const current = worker;
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => onError(new Error(op + " timed out")), timeoutMS);
      function cleanup() {
        clearTimeout(timeout);
        current.removeEventListener("message", onMessage);
        current.removeEventListener("error", onError);
        current.removeEventListener("messageerror", onError);
      }
      function onError(event) {
        cleanup();
        reject(event instanceof Error ? event : new Error(event.message || "Worker error in " + op));
      }
      function onMessage(event) {
        if (event.data?.id !== id) return;
        cleanup();
        if ("error" in event.data) reject(new Error(event.data.error));
        else resolve(event.data.value);
      }
      current.addEventListener("message", onMessage);
      current.addEventListener("error", onError);
      current.addEventListener("messageerror", onError);
      try { current.postMessage({id, store, op, ...fields}); }
      catch (error) { onError(error); }
    });
  }
  async function restartWorker() {
    if (!worker) throw new Error("cannot restart an unopened Worker");
    worker.terminate(); // Deliberately do not call Go DB close/checkpoint.
    worker = undefined;
    // Serialize acquisition behind the discarded Worker's OPFS lease; no
    // fixed sleep, no contact with the Go engine, and no durability shortcut.
    const timeout = AbortSignal.timeout(timeoutMS);
    await navigator.locks.request(workerLeasePrefix + store, {signal: timeout}, () => {});
    return null;
  }
  async function runOperation(op, first, second) {
    if (op === "restart") return restartWorker();
    if (op === "batch") return sendToWorker(op, {entries: decodePairs(first)});
    if (op === "scan") return sendToWorker(op, {lo: first, hi: second});
    if (op === "set") return sendToWorker(op, {key: first, value: second});
    if (op === "get" || op === "delete") return sendToWorker(op, {key: first});
    return sendToWorker(op, {});
  }
  function complete(op, status, output, detail) {
    try {
      const cap = instance.exports.response_cap();
      if (output.byteLength > cap) throw new Error(op + " exceeds Rust response capacity");
      memory(instance.exports.response_ptr(), output.byteLength).set(output);
      pending = false; // the Rust completion may synchronously submit its next operation
      trace.push(op);
      switch (instance.exports.complete(status, output.byteLength)) {
        case 0: return;
        case 1: finish({store, verifiedOperations: trace}); return;
        default: fail(new Error("Rust verification failed at " + op + (detail ? ": " + detail : ""))); return;
      }
    } catch (error) { fail(error); }
  }
  function transferRequest(op, first, second) {
    queueMicrotask(async () => {
      try {
        const v = await runOperation(op, first, second);
        if (op === "get") {
          if (v === null) return complete(op, 1, empty);
          return complete(op, 0, bytes(v, "get response", maxValue));
        }
        if (op === "open") {
          if (typeof v !== "string") throw new Error("invalid open response");
          return complete(op, 0, utf8.encode(v));
        }
        if (op === "scan") return complete(op, 0, encodePairs(v, instance.exports.response_cap()));
        if (v !== null) throw new Error("expected null acknowledgement");
        return complete(op, 0, empty);
      } catch (error) {
        // Status 2 is never a successful or missing-data reply.
        complete(op, 2, empty, String(error));
      }
    });
  }
  const imports = {treedb_worker: {
    request(code, ap, al, bp, bl) {
      const op = operations[code];
      if (!op || pending) return 0;
      try {
        // Copy both request slices before yielding instead of retaining Rust
        // pointers into memory that the caller can overwrite or grow.
        const first = memory(ap, al).slice(), second = memory(bp, bl).slice();
        pending = true;
        transferRequest(op, first, second);
        return 1;
      } catch {
        return 0;
      }
    }
  }};
  try {
    ({instance} = await WebAssembly.instantiateStreaming(fetch(rustURL), imports));
    if (instance.exports.start() !== 0) throw new Error("Rust client failed to issue initial open");
    return await done;
  } finally {
    worker?.terminate();
  }
}
