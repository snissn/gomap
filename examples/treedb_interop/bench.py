#!/usr/bin/env python3
"""Run all three actual engines plus no-op boundary controls on fresh temporary DBs."""
import argparse
import collections
import csv
import os
import statistics as st
import subprocess
import tempfile
import time
from pathlib import Path

P = Path(__file__).resolve().parent
os.chdir(P)

OP_NAMES = {0: "warm_get", 1: "sync_update", 2: "noop_io"}


def parse_args():
    ap = argparse.ArgumentParser(description="Benchmark Go, Rust FFI, and Wasm TreeDB interop + no-op controls.")
    ap.add_argument("root", nargs="?", default=".", help="Directory on the target filesystem for temporary DBs")
    ap.add_argument("--smoke", action="store_true", help="Single short repetition")
    ap.add_argument("--reps", type=int, default=None, help="Override repetition count (default 6, or 1 with --smoke)")
    ap.add_argument("--warmup-writes", action="store_true", help="Warm up WAL/memtable before timing sync_update")
    ap.add_argument("--csv", default="results.csv", help="Output CSV filename (default results.csv)")
    return ap.parse_args()


def cmd(args, env=None):
    start = time.monotonic_ns()
    r = subprocess.run(
        [str(x) for x in args],
        check=True,
        capture_output=True,
        text=True,
        env=dict(os.environ, GOMAXPROCS="4", **(env or {})),
    )
    return r.stdout.strip(), time.monotonic_ns() - start


def csum(n):
    return sum(((i * 17 + (i >> 8)) & 255) + ((i * 17 + 127 * 13 + (i >> 8)) & 255) for i in range(16384)) * (
        n // 16384
    )


def main():
    args = parse_args()
    root = Path(args.root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    reps = args.reps if args.reps is not None else (1 if args.smoke else 6)
    extra_env = {"WARMUP_WRITES": "1"} if args.warmup_writes else {}

    workloads = [
        (2, 1, 524288),
        (2, 64, 524288),
        (0, 1, 524288),
        (0, 64, 524288),
        (1, 1, 1024),
        (1, 64, 1024),
    ]
    if args.smoke:
        workloads = [
            (2, 1, 16384),
            (2, 64, 16384),
            (0, 1, 16384),
            (0, 64, 16384),
            (1, 1, 64),
            (1, 64, 64),
        ]

    samples = collections.defaultdict(list)
    alloc_bytes = collections.defaultdict(list)
    alloc_objs = collections.defaultdict(list)

    with tempfile.TemporaryDirectory(prefix="treedb-interop-", dir=root) as tmp, open(
        args.csv, "w", newline=""
    ) as f:
        w = csv.writer(f)
        w.writerow(
            [
                "path",
                "op",
                "width",
                "keys",
                "rep",
                "ns",
                "ns_per_key",
                "ns_per_call",
                "process_wall_ms",
                "checksum",
                "go_bytes_per_key",
                "go_allocs_per_key",
            ]
        )
        f.flush()
        lanes = ["go", "rust", "wasm"]
        paths = {}
        for lane in lanes:
            for workload in ["read", "update1", "update64"]:
                p = Path(tmp) / (lane + workload)
                cmd(["bin/direct", p, "seed"])
                cmd(["bin/direct", p, "verify"])
                paths[lane, workload] = p

        for rep in range(reps):
            # Rotate lane order to balance host and filesystem conditions.
            for op, b, n in workloads:
                for lane in lanes[rep % 3 :] + lanes[: rep % 3]:
                    if op == 1:
                        path = paths[lane, "update" + str(b)]
                    else:
                        path = paths[lane, "read"]
                    rev = 1 + rep % 2
                    run_args = [{"go": "bin/direct", "rust": "bin/rust", "wasm": "bin/wasmhost"}[lane], path, "run", op, b, n]
                    if lane == "wasm":
                        run_args.append("bin/guest.wasm")
                    env = dict(extra_env, REV=str(rev)) if op == 1 else {}
                    out, wall = cmd(run_args, env)
                    ns, c, bytes_allocated, objects_allocated = map(int, out.split(","))
                    expected_csum = csum(n) if op == 0 else 0
                    assert c == expected_csum, (run_args, c, expected_csum)
                    if op == 1:
                        cmd(["bin/direct", path, "verify-change", n, rev])
                    ns_per_key = ns / n
                    ns_per_call = ns_per_key * b
                    op_name = OP_NAMES[op]
                    w.writerow(
                        [
                            lane,
                            op_name,
                            b,
                            n,
                            rep + 1,
                            ns,
                            ns_per_key,
                            ns_per_call,
                            wall / 1e6,
                            c,
                            bytes_allocated / n,
                            objects_allocated / n,
                        ]
                    )
                    f.flush()
                    samples[(op_name, b, lane)].append(ns_per_key)
                    alloc_bytes[(op_name, b, lane)].append(bytes_allocated / n)
                    alloc_objs[(op_name, b, lane)].append(objects_allocated / n)
                    print(f"{lane} {op_name} w={b} rep={rep+1} {ns_per_key:.1f} ns/key ({ns_per_call:.1f} ns/call)", flush=True)

    print("\n=== Median Summary ===")
    print(
        f"{'Workload':<16} {'Width':>5} {'Direct Go':>14} {'Native Rust':>14} {'Wasm Hosted':>14} "
        f"{'Rust Target*':>14} {'Wasm Target*':>14} {'Go B/k':>9} {'Go A/k':>8}"
    )
    for op_name in ["noop_io", "warm_get", "sync_update"]:
        for b in [1, 64]:
            g = st.median(samples[(op_name, b, "go")])
            r = st.median(samples[(op_name, b, "rust")])
            wm = st.median(samples[(op_name, b, "wasm")])
            gb = st.median(alloc_bytes[(op_name, b, "go")])
            ga = st.median(alloc_objs[(op_name, b, "go")])
            if op_name == "warm_get":
                ng = st.median(samples[("noop_io", b, "go")])
                nr = st.median(samples[("noop_io", b, "rust")])
                nw = st.median(samples[("noop_io", b, "wasm")])
                rt = f"{g + (nr - ng):.1f} ns"
                wt = f"{g + (nw - ng):.1f} ns"
            else:
                rt = "-"
                wt = "-"
            print(
                f"{op_name:<16} {b:>5} {g:>11.1f} ns {r:>11.1f} ns {wm:>11.1f} ns "
                f"{rt:>14} {wt:>14} {gb:>9.1f} {ga:>8.4f}"
            )
    print("*Target = Direct Go warm_get + (Lane noop_io - Direct Go noop_io)")


if __name__ == "__main__":
    main()
