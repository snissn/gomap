"use strict";
const assert = require("node:assert/strict");
const {createReadStream} = require("node:fs");
const http = require("node:http");
const path = require("node:path");
const {chromium} = require("playwright");

async function main() {
  const [engineAssets, browserPath] = process.argv.slice(2);
  assert(engineAssets, "pass the engine asset directory, optional Chromium executable");
  const allowed = new Map([
    ["/rust-demo/", [__dirname, "index.html", "text/html"]],
    ["/rust-demo/transport.js", [__dirname, "transport.js", "text/javascript"]],
    ["/rust-demo/demo.wasm", [__dirname, "demo.wasm", "application/wasm"]],
    ["/worker.js", [engineAssets, "worker.js", "text/javascript"]],
    ["/opfs.js", [engineAssets, "opfs.js", "text/javascript"]],
    ["/wasm_exec.js", [engineAssets, "wasm_exec.js", "text/javascript"]],
    ["/treedb.wasm", [engineAssets, "treedb.wasm", "application/wasm"]],
  ]);
  const requests = [];
  const server = http.createServer((request, response) => {
    requests.push([request.method, request.url]);
    const asset = allowed.get(request.url);
    if (request.method !== "GET" || !asset) { response.writeHead(404).end(); return; }
    const [dir, file, type] = asset;
    const stream = createReadStream(path.join(dir, file));
    stream.once("open", () => {
      response.writeHead(200, {"Content-Type": type});
      stream.pipe(response);
    });
    stream.once("error", () => response.writeHead(404).end());
  });
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  let browser;
  try {
    browser = await chromium.launch({executablePath: browserPath, headless: true});
    const page = await browser.newPage();
    page.on("pageerror", error => console.error(error));
    await page.goto("http://127.0.0.1:" + server.address().port + "/rust-demo/");
    await page.getByRole("button", {name: "Run CRUD and restart test"}).click();
    const expected = [
      "open", "set", "get", "batch", "get", "scan", "delete", "get", "restart", "open",
      "get", "get", "get", "get", "scan", "checkpoint", "close",
    ];
    const result = page.locator("#result[data-pass]");
    await result.waitFor({timeout: 90_000});
    assert.equal(await result.textContent(), "PASS: " + expected.join(" → "));
    assert(requests.every(([method, url]) => method === "GET" && allowed.has(url)), JSON.stringify(requests));
    assert(requests.some(([, url]) => url === "/treedb.wasm"));
    assert(requests.some(([, url]) => url === "/rust-demo/demo.wasm"));
    console.log(JSON.stringify({chromium: browser.version(), verifiedOperations: expected, requests}));
  } finally {
    await browser?.close();
    server.close();
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
