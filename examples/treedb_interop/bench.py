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

DIR = Path(__file__).resolve().parent
os.chdir(DIR)

OP_NAMES = {0: "warm_get", 1: "sync_update", 2: "noop_control"}


def parse_args():
    ap = argparse.ArgumentParser(
        description="Benchmark Go, Rust FFI, and Wasm TreeDB interop + no-op controls."
    )
    ap.add_argument(
        "root",
        nargs="?",
        default=".",
        help="Directory on the target filesystem for temporary DBs",
    )
    ap.add_argument("--smoke", action="store_true", help="Single short repetition")
    ap.add_argument(
        "--reps",
        type=int,
        default=None,
        help="Override repetition count (default 6, or 1 with --smoke)",
    )
    ap.add_argument(
        "--warmup-writes",
        action="store_true",
        help="Warm up WAL/memtable before timing sync_update",
    )
    ap.add_argument(
        "--csv",
        default="results.csv",
        help="Output CSV filename (default results.csv)",
    )
    return ap.parse_args()


def run_cmd(args, env=None):
    start = time.monotonic_ns()
    proc = subprocess.run(
        [str(x) for x in args],
        check=True,
        capture_output=True,
        text=True,
        env=dict(os.environ, GOMAXPROCS="4", **(env or {})),
    )
    return proc.stdout.strip(), time.monotonic_ns() - start


def expected_read_checksum(total_keys):
    return sum(
        ((i * 17 + (i >> 8)) & 255) + ((i * 17 + 127 * 13 + (i >> 8)) & 255)
        for i in range(16384)
    ) * (total_keys // 16384)


def main():
    args = parse_args()
    root = Path(args.root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    reps = args.reps if args.reps is not None else (1 if args.smoke else 6)
    extra_env = {"WARMUP_WRITES": "1"} if args.warmup_writes else {}

    # (op, batch_size, total_keys)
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
        writer = csv.writer(f)
        writer.writerow(
            [
                "lane",
                "op",
                "batch_size",
                "total_keys",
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
        db_dirs = {}
        for lane in lanes:
            for workload in ["read", "update1", "update64"]:
                db_dir = Path(tmp) / (lane + workload)
                run_cmd(["bin/direct", db_dir, "seed"])
                run_cmd(["bin/direct", db_dir, "verify"])
                db_dirs[lane, workload] = db_dir

        for rep in range(reps):
            # Rotate lane order to balance host and filesystem conditions.
            for op, batch_size, total_keys in workloads:
                for lane in lanes[rep % 3 :] + lanes[: rep % 3]:
                    if op == 1:
                        db_dir = db_dirs[lane, "update" + str(batch_size)]
                    else:
                        db_dir = db_dirs[lane, "read"]
                    rev = 1 + rep % 2
                    run_args = [
                        {"go": "bin/direct", "rust": "bin/rust", "wasm": "bin/wasmhost"}[lane],
                        db_dir,
                        "run",
                        op,
                        batch_size,
                        total_keys,
                    ]
                    if lane == "wasm":
                        run_args.append("bin/guest.wasm")
                    env = dict(extra_env, REV=str(rev)) if op == 1 else {}
                    out, wall = run_cmd(run_args, env)
                    ns, checksum, bytes_allocated, objects_allocated = map(int, out.split(","))
                    want_checksum = expected_read_checksum(total_keys) if op == 0 else 0
                    assert checksum == want_checksum, (run_args, checksum, want_checksum)
                    if op == 1:
                        run_cmd(["bin/direct", db_dir, "verify-change", total_keys, rev])
                    ns_per_key = ns / total_keys
                    ns_per_call = ns_per_key * batch_size
                    op_name = OP_NAMES[op]
                    writer.writerow(
                        [
                            lane,
                            op_name,
                            batch_size,
                            total_keys,
                            rep + 1,
                            ns,
                            ns_per_key,
                            ns_per_call,
                            wall / 1e6,
                            checksum,
                            bytes_allocated / total_keys,
                            objects_allocated / total_keys,
                        ]
                    )
                    f.flush()
                    samples[(op_name, batch_size, lane)].append(ns_per_key)
                    alloc_bytes[(op_name, batch_size, lane)].append(bytes_allocated / total_keys)
                    alloc_objs[(op_name, batch_size, lane)].append(objects_allocated / total_keys)
                    print(
                        f"{lane} {op_name} batch={batch_size} rep={rep+1} "
                        f"{ns_per_key:.1f} ns/key ({ns_per_call:.1f} ns/call)",
                        flush=True,
                    )

    print("\n=== Median Summary ===")
    print(
        f"{'Workload':<16} {'Batch':>5} {'Direct Go':>14} {'Native Rust':>14} {'Wasm Hosted':>14} "
        f"{'Rust Target*':>14} {'Wasm Target*':>14} {'Go B/key':>9} {'Go allocs/key':>13}"
    )
    for op_name in ["noop_control", "warm_get", "sync_update"]:
        for batch_size in [1, 64]:
            g = st.median(samples[(op_name, batch_size, "go")])
            r = st.median(samples[(op_name, batch_size, "rust")])
            wm = st.median(samples[(op_name, batch_size, "wasm")])
            gb = st.median(alloc_bytes[(op_name, batch_size, "go")])
            ga = st.median(alloc_objs[(op_name, batch_size, "go")])
            if op_name == "warm_get":
                ng = st.median(samples[("noop_control", batch_size, "go")])
                nr = st.median(samples[("noop_control", batch_size, "rust")])
                nw = st.median(samples[("noop_control", batch_size, "wasm")])
                rt = f"{g + (nr - ng):.1f} ns"
                wt = f"{g + (nw - ng):.1f} ns"
            else:
                rt = "-"
                wt = "-"
            print(
                f"{op_name:<16} {batch_size:>5} {g:>11.1f} ns {r:>11.1f} ns {wm:>11.1f} ns "
                f"{rt:>14} {wt:>14} {gb:>9.1f} {ga:>13.4f}"
            )
    print("*Target = Direct Go warm_get + (Lane noop_control - Direct Go noop_control)")


if __name__ == "__main__":
    main()
