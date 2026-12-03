// Browser worker; no blocking call on the UI thread. Wasm supplies the packed keys,
// receives the response bytes in its linear memory, then checks every byte in Rust.
self.onmessage = async ({ data: totalKeys }) => {
  try {
    const wasm = (
      await WebAssembly.instantiateStreaming(fetch('/guest.wasm'), {
        treedb: {
          tdb_io() {
            throw Error('native import unused by browser adapter');
          },
        },
      })
    ).instance.exports;
    wasm.setup(0);

    const readBatch = async (startIdx, batchSize) => {
      const keyOffset = wasm.keys_at(startIdx);
      const outOffset = wasm.result_ptr();
      const response = await fetch('/get', {
        method: 'POST',
        body: new Uint8Array(wasm.memory.buffer, keyOffset, 8 * batchSize),
      });
      if (!response.ok) {
        throw Error('http ' + response.status);
      }
      const bytes = new Uint8Array(await response.arrayBuffer());
      if (bytes.length !== batchSize * 128) {
        throw Error('short');
      }
      new Uint8Array(wasm.memory.buffer, outOffset, bytes.length).set(bytes);
      const checksum = wasm.check_rows(startIdx, batchSize);
      if (checksum < 0) {
        throw Error('value mismatch');
      }
      return checksum;
    };

    for (let i = 0; i < 256; i += 64) {
      await readBatch(i, 64);
    }
    for (let i = 0; i < 16; i++) {
      await readBatch(i, 1);
    }

    const results = [];
    for (let rep = 0; rep < 4; rep++) {
      for (const batchSize of rep % 2 ? [64, 1] : [1, 64]) {
        let checksum = 0;
        const startMs = performance.now();
        for (let i = 0; i < totalKeys; i += batchSize) {
          checksum += await readBatch(i, batchSize);
        }
        results.push({
          rep: rep + 1,
          batch_size: batchSize,
          total_keys: totalKeys,
          ms: performance.now() - startMs,
          checksum,
        });
      }
    }
    postMessage({ results });
  } catch (err) {
    postMessage({ error: String(err) });
  }
};
