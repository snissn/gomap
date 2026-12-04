#!/usr/bin/env python3
"""Benchmark browser Worker + Rust/Wasm guest over same-origin localhost HTTP."""
import csv
import os
import pathlib
import subprocess
import sys
import tempfile
from playwright.sync_api import sync_playwright

DIR = pathlib.Path(__file__).resolve().parent
os.chdir(DIR)

with tempfile.TemporaryDirectory(dir=sys.argv[1]) as db_dir:
    subprocess.run(["bin/direct", db_dir, "seed"], check=True)
    host = subprocess.Popen(
        ["bin/browserhost", db_dir, str(DIR)],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        addr = host.stdout.readline().strip()
        with sync_playwright() as pw:
            browser = pw.chromium.launch(executable_path=sys.argv[2], headless=True)
            page = browser.new_page()
            page.goto("http://" + addr)
            result = page.evaluate(
                """async () => {
                    return await new Promise((resolve, reject) => {
                        const worker = new Worker('/worker.js');
                        worker.onmessage = e => resolve(e.data);
                        worker.onerror = reject;
                        worker.postMessage(1024);
                    });
                }"""
            )
            assert not result.get("error"), result
            rows = result["results"]
            expected_checksum = sum(
                ((i * 17 + (i >> 8)) & 255) + ((i * 17 + 127 * 13 + (i >> 8)) & 255)
                for i in [(i * 40503) & 16383 for i in range(1024)]
            )
            assert len(rows) == 8 and all(row["checksum"] == expected_checksum for row in rows), rows
            with open("browser-results.csv", "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=rows[0])
                writer.writeheader()
                writer.writerows(rows)
            print("browser", browser.version, rows, flush=True)
            browser.close()
    finally:
        host.terminate()
        host.wait()
