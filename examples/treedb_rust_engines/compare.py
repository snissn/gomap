#!/usr/bin/env python3
"""Run three native Rust storage lanes, rotating placement on one filesystem."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import selectors
import signal
from statistics import median
import subprocess
import sys
import tempfile
import time

ENGINES = ("treedb", "redb", "fjall")
WIDTHS = (128, 4096)
KINDS = ("load64", "set_sync", "update64", "get", "scan64", "delete_sync",
         "mixed_atomic64", "mixed_1", "mixed_2")


def invoke(binary, engine, store, n, width, singles, mixed, strace_log=None):
    cmd = [str(binary), engine, str(store), str(n), str(width), str(singles), str(mixed)]
    if strace_log is not None:
        cmd = ["strace", "-f", "-qq", "-c", "-e", "trace=fsync,fdatasync,msync,sync_file_range",
               "-o", str(strace_log), *cmd]
    p = subprocess.run(cmd, env={**os.environ, "GOMAXPROCS": "1"}, text=True,
                       capture_output=True, timeout=360)
    if p.returncode:
        raise RuntimeError(f"{engine} width={width} status={p.returncode}: {p.stderr!r}")
    d = json.loads(p.stdout)
    if d["engine"] != engine or d["initial_records"] != n or d["value_bytes"] != width:
        raise RuntimeError(f"{engine} produced mismatched data identity")
    expected = {
        "load64": (n // 64, n),
        "set_sync": (singles, singles),
        "update64": (n // 128, n // 2),
        "get": (n, n),
        "scan64": (2 * n // 64, 2 * n),
        "delete_sync": (min(singles, n // 8), min(singles, n // 8)),
        "mixed_atomic64": (max(1, n // 512), max(1, n // 512) * 64),
        "mixed_1": (mixed // 2, mixed // 2),
        "mixed_2": (mixed // 2, mixed // 2),
    }
    for kind in KINDS:
        p = d["phases"][kind]
        requests, rows = expected[kind]
        if (p["acknowledged"] != requests or p["requests"] != requests or p["rows"] != rows
                or p["errors"] != 0 or len(p["call_ns"]) != requests):
            raise RuntimeError(f"{engine} phase {kind} changed the requested/acknowledged work")
    if [b["label"] for b in d["boundaries"]] != ["after-load", "after-mutations", "mixed_1", "mixed_2"]:
        raise RuntimeError(f"{engine} did not verify all durable reopen boundaries")
    if sum(d["mixed_counts"]) != mixed or any(b["verified_live"]+b["verified_misses"] != n
                                              for b in d["boundaries"]):
        raise RuntimeError(f"{engine} changed the workload or oracle coverage")
    return d


def combined_mixed(d):
    cells = [d["phases"][kind] for kind in ("mixed_1", "mixed_2")]
    durations = sorted(t for p in cells for t in p["call_ns"])
    rows = sum(p["rows"] for p in cells)
    return {
        "engine_rows_per_s": rows*1e9 / max(1, sum(durations)),
        "wall_rows_per_s": rows*1e9 / max(1, sum(p["elapsed_ns"] for p in cells)),
        "p50_us": durations[(50*len(durations)+99)//100-1]/1e3,
        "p99_us": durations[(99*len(durations)+99)//100-1]/1e3,
    }


def summarize(runs):
    table = {}
    ratios = ("engine_rows_per_s", "wall_rows_per_s", "p50_us", "p99_us")
    for width, engines in runs.items():
        table[width] = {}
        for name, reps in engines.items():
            table[width][name] = {}
            for kind in KINDS[:-2] + ("mixed",):
                rows = [combined_mixed(d) if kind == "mixed" else d["phases"][kind] for d in reps]
                table[width][name][kind] = {k: median(r[k] for r in rows) for k in ratios}
            table[width][name]["settled"] = {
                "closed_apparent_bytes": median(d["boundaries"][-1]["closed_disk"]["apparent"] for d in reps),
                "closed_allocated_bytes": median(d["boundaries"][-1]["closed_disk"]["allocated"] for d in reps),
                "verified_live": median(d["boundaries"][-1]["verified_live"] for d in reps),
                "initial_open_ms": median(d["open_ns"] for d in reps)/1e6,
                "final_reopen_ms": median(d["boundaries"][-1]["reopen_ns"] for d in reps)/1e6,
                "final_settle_ms": median(d["boundaries"][-1]["settle_ns"] for d in reps)/1e6,
                "final_close_ms": median(d["boundaries"][-1]["close_ns"] for d in reps)/1e6,
                "rss_mib": median(d["reopened_current_rss_kib"] for d in reps)/1024,
                "peak_rss_mib": median(d["process_peak_rss_kib"] for d in reps)/1024,
            }
    return table


def crash_fixture(binary, name, volume):
    env = {**os.environ, "GOMAXPROCS": "1"}
    with tempfile.TemporaryDirectory(prefix=f"{name}-kill-", dir=volume) as tmp:
        for width in WIDTHS:
            root = Path(tmp)/str(width)
            root.mkdir(mode=0o700)
            cmd = [str(binary), "crash-write", name, str(root), str(width)]
            with subprocess.Popen(cmd, env=env, text=True, stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL) as child:
                try:
                    with selectors.DefaultSelector() as ready:
                        ready.register(child.stdout, selectors.EVENT_READ)
                        if not ready.select(timeout=30):
                            raise RuntimeError(f"{name} {width}-byte writer missed ACK deadline")
                        ack = child.stdout.readline().strip()
                    if ack != f"ACK {child.pid} 4" or child.poll() is not None:
                        raise RuntimeError(f"{name} unexpected ACK/exit: {ack!r}")
                finally:
                    if child.poll() is None:
                        child.kill()
                if child.wait(timeout=10) != -signal.SIGKILL:
                    raise RuntimeError(f"{name} writer did not exit by SIGKILL")
            result = subprocess.run([str(binary), "crash-verify", name, str(root), str(width)],
                                    env=env,capture_output=True,text=True,timeout=60)
            if result.returncode or result.stdout.strip() != "recovered":
                raise RuntimeError(f"{name} {width}-byte recovery failed: {result.stderr!r}")
            yield {"engine": name, "width": width, "durable_ack_count":4,
                   "signal": "SIGKILL", "separate_process_exact_bytes":True}


def main(args):
    binaries = {
        "treedb": Path(args.treedb_binary).resolve(strict=True),
        "redb": Path(args.peer_binary).resolve(strict=True),
        "fjall": Path(args.peer_binary).resolve(strict=True),
    }
    if binaries["treedb"] == binaries["redb"]:
        raise RuntimeError("peers need an executable which does not link the Go runtime")
    dest = Path(args.results).resolve()
    dest.mkdir(mode=0o700, parents=True, exist_ok=False)
    volume = Path(args.volume).resolve(strict=True)
    st_dev = volume.stat().st_dev
    mounted = subprocess.check_output(
        ["findmnt", "-n", "-o", "SOURCE,FSTYPE,TARGET", "-T", str(volume)], text=True
    ).strip()
    known_volatile = {"tmpfs", "ramfs"}
    if mounted.split()[1] in known_volatile and not args.allow_volatile_smoke:
        raise RuntimeError(f"refusing volatile measured storage: {mounted}")
    cpu = next((x.split(":", 1)[1].strip() for x in Path("/proc/cpuinfo").read_text().splitlines()
                if x.startswith("model name")), "unknown")
    binary_shas = {}
    for lane, binary in binaries.items():
        with binary.open("rb") as f:
            binary_shas[lane] = hashlib.file_digest(f, "sha256").hexdigest()
    if binary_shas["treedb"] == binary_shas["redb"]:
        raise RuntimeError("TreeDB and peer executables have identical contents")
    config = {
        "n": args.records, "singles": args.single_updates, "mixed": args.mixed,
        "reps": args.reps, "mount": mounted, "device_id": st_dev,
        "platform": platform.platform(), "cpu": cpu, "binary_sha256": binary_shas,
        "engine_source_commit": args.engine_source_commit,
        "clock_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "method": "one caller per native process, stock caches, 90/8/2 schedule, benchmark two windows",
    }
    (dest/"environment.json").write_text(json.dumps(config, indent=2)+"\n")
    runs = {width: {name: [] for name in ENGINES} for width in WIDTHS}
    for width in WIDTHS:
        for rep in range(args.reps):
            offset = (rep + WIDTHS.index(width)) % len(ENGINES)
            for name in ENGINES[offset:] + ENGINES[:offset]:
                print(f"width {width} : round {rep+1}/{args.reps} : {name}", file=sys.stderr, flush=True)
                with tempfile.TemporaryDirectory(prefix=f"{name}-{width}-", dir=volume) as temp:
                    root = Path(temp)
                    if root.stat().st_dev != st_dev:
                        raise RuntimeError("store filesystem differs from declared volume")
                    d = invoke(binaries[name],name,root,args.records,width,args.single_updates,args.mixed)
                runs[width][name].append(d)
                raw = json.dumps(d, separators=(",", ":")).encode()
                (dest/f"{name}-{width}-r{rep+1}.json.gz").write_bytes(gzip.compress(raw,mtime=0))
        sizes = runs[width]
        signatures = {tuple(d["mixed_counts"]) for lane in sizes.values() for d in lane}
        if len(signatures) != 1:
            raise RuntimeError(f"mismatched mixed operation schedules: {signatures}")
    summary = {"config": config, "medians": summarize(runs)}
    (dest/"summary.json").write_text(json.dumps(summary,indent=2,sort_keys=True)+"\n")
    if args.crash:
        recovered = []
        for name in ENGINES:
            recovered.extend(crash_fixture(binaries[name],name,volume))
        (dest/"crash.json").write_text(json.dumps(recovered,indent=2)+"\n")

    if args.trace:
        # A different small correctness-only fixture: never mix tracing overhead into timings.
        for name in ENGINES:
            with tempfile.TemporaryDirectory(prefix=f"{name}-trace-",dir=volume) as root:
                invoke(binaries[name],name,Path(root),128,128,32,128,dest/f"{name}-sync.trace")
    print(json.dumps(summary,indent=2,sort_keys=True))


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("treedb_binary")
    p.add_argument("peer_binary", help="same harness source compiled with native-peers and no Go archive")
    p.add_argument("volume",help="existing private block-backed root for disposable databases")
    p.add_argument("results",help="new path for receipts, outside the DB roots")
    p.add_argument("--records",type=int,default=16384)
    p.add_argument("--single-updates",type=int,default=1024)
    p.add_argument("--mixed",type=int,default=32768)
    p.add_argument("--reps",type=int,default=3)
    p.add_argument("--engine-source-commit",required=True)
    p.add_argument("--trace",action="store_true")
    p.add_argument("--crash",action="store_true")
    p.add_argument("--allow-volatile-smoke",action="store_true")
    main(p.parse_args())
