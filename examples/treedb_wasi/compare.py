#!/usr/bin/env python3
"""Alternate fresh Rust/WASI and native TreeDB runs on the same filesystem."""
import argparse
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import tempfile


PHASES = ("set_sync", "write_sync_batch", "get", "scan64")
STAGES = ("startup_ms", "open_ms", "checkpoint_ms", "close_ms")


def run(tool, root, n, lane, guest):
    exe = str(Path(tool).resolve(strict=True))
    if lane == "wasi":
        command = [exe, str(guest), str(root), "bench", str(n), "--echo"]
    else:
        command = [exe, str(root), str(n)]
    p = subprocess.run(command, capture_output=True, text=True, check=False, timeout=180)
    if p.returncode:
        raise RuntimeError(f"{lane} exit={p.returncode}: {p.stdout!r} {p.stderr!r}")
    stats = json.loads(p.stdout)
    for phase in PHASES:
        count = n // 64 if phase in ("write_sync_batch", "scan64") else n
        if stats[phase]["operations"] != n or stats[phase]["requests"] != count:
            raise RuntimeError(f"{lane} unexpected work in {phase}: {stats[phase]!r}")
    return stats


def compare(args):
    n = args.count
    if not 64 <= n <= 65536 or n & (n - 1) or args.reps < 1:
        raise ValueError("count must be a power of two from 64 to 65536; use at least one repetition")
    guest = Path(args.wasm).resolve(strict=True)
    runs = {"wasi": [], "native": []}
    with tempfile.TemporaryDirectory(prefix="treedb-wasi-bench-", dir=args.tmpdir) as folder:
        base = Path(folder).resolve()
        fs = subprocess.run(
            ["findmnt", "--noheadings", "--output", "FSTYPE", "--target", str(base)],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
        device = base.stat().st_dev
        for i in range(args.reps):
            for lane in (("native", "wasi") if i % 2 == 0 else ("wasi", "native")):
                root = base / f"{i}-{lane}"
                root.mkdir(mode=0o700)
                if root.stat().st_dev != device:
                    raise RuntimeError("benchmark roots are not on the same filesystem")
                print(f"repetition {i+1}/{args.reps}: {lane}", file=sys.stderr, flush=True)
                runs[lane].append(run(getattr(args, lane), root, n, lane, guest))
    summary = {}
    for lane, reps in runs.items():
        phase_keys = PHASES + (("echo",) if lane == "wasi" else ())
        summary[lane] = {
            phase: {
                key: statistics.median(rep[phase][key] for rep in reps)
                for key in ("ops_per_second", "p50_us", "p95_us", "p99_us")
            } for phase in phase_keys
        }
        summary[lane].update({
            stage: statistics.median(rep[stage] for rep in reps) for stage in STAGES
        })
    return {
        "count_per_phase": n, "repetitions": args.reps, "filesystem": fs,
        "device_id": device, "platform": platform.platform(), "warm_rows_checked": True,
        "durability": "wal_on_sync; synced single and 64-row batch; checkpoint before reads",
        "medians": summary, "runs": runs,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("native")
    cli.add_argument("wasi")
    cli.add_argument("wasm")
    cli.add_argument("--count", type=int, default=1024)
    cli.add_argument("--reps", type=int, default=3)
    cli.add_argument("--tmpdir", default=os.environ.get("TMPDIR", "/tmp"))
    print(json.dumps(compare(cli.parse_args()), sort_keys=True, indent=2))
