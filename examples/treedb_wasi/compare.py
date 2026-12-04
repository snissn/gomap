#!/usr/bin/env python3
"""Run direct Go, native Rust/cgo and native Rust/WASI with the same durable data."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import tempfile


PHASES = ("set_sync", "write_sync_batch", "get", "get_batch", "scan64")
BATCH_PHASES = ("write_sync_batch", "get_batch", "scan64")
STAGES = ("startup_ms", "open_ms", "reopen_ms", "close_ms")
LANES = ("native", "cabi", "wasi")
CONTROLS = {"cabi": "noop", "wasi": "echo"}


def checked_run(exe, root, n, lane, guest):
    if lane == "wasi":
        command = [str(exe), str(guest), str(root), "bench", str(n), "--echo"]
    else:
        command = [str(exe), str(root), str(n)]
    env = {**os.environ, "GOMAXPROCS": "1"}
    p = subprocess.run(command, capture_output=True, text=True, check=False,
                       timeout=180, env=env)
    if p.returncode:
        raise RuntimeError(f"{lane} exit={p.returncode}: {p.stdout!r} {p.stderr!r}")
    stats = json.loads(p.stdout)
    for phase in PHASES + ((CONTROLS[lane],) if lane in CONTROLS else ()):
        expected = n // 64 if phase in BATCH_PHASES else n
        cell = stats[phase]
        if cell["operations"] != n or cell["requests"] != expected:
            raise RuntimeError(f"{lane} unexpected work in {phase}: {cell!r}")
    return stats


def compare(args):
    n = args.count
    if not 64 <= n <= 65536 or n & (n - 1) or args.reps < 1:
        raise ValueError("count must be a power of two from 64 to 65536; use at least one repetition")
    executables = {lane: Path(getattr(args, lane)).resolve(strict=True) for lane in LANES}
    guest = Path(args.wasm).resolve(strict=True)
    artifact_files = {**executables, "guest": guest}
    if args.archive:
        artifact_files["cabi_archive"] = Path(args.archive).resolve(strict=True)
    artifact_hashes = {}
    for label, file in artifact_files.items():
        with file.open("rb") as data:
            artifact_hashes[label] = hashlib.file_digest(data, "sha256").hexdigest()
    runs = {lane: [] for lane in LANES}
    order = []
    with tempfile.TemporaryDirectory(prefix="treedb-three-lane-bench-", dir=args.tmpdir) as folder:
        base = Path(folder).resolve()
        fs = subprocess.run(
            ["findmnt", "--noheadings", "--output", "FSTYPE", "--target", str(base)],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
        device = base.stat().st_dev
        for i in range(args.reps):
            rotation = i % len(LANES)
            order.append(LANES[rotation:] + LANES[:rotation])
            for lane in order[-1]:
                root = base / f"{i}-{lane}"
                root.mkdir(mode=0o700)
                if root.stat().st_dev != device:
                    raise RuntimeError("benchmark roots are not on the same filesystem")
                print(f"repetition {i+1}/{args.reps}: {lane}", file=sys.stderr, flush=True)
                runs[lane].append(checked_run(executables[lane], root, n, lane, guest))
    summary = {}
    for lane, reps in runs.items():
        phase_keys = PHASES + ((CONTROLS[lane],) if lane in CONTROLS else ())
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
        "durability": "default wal_on_sync; synced singles and 64-row batches; close/reopen before reads",
        "boundaries": {"scan": "inclusive start, maximum 64 rows, no upper key",
                       "get_batch": "single snapshot for each 64-key batch",
                       "cabi_noop": "8/128 pointer/handle shape check, no payload copied",
                       "wasi_echo": "checked 128-byte mailbox round trip, no storage"},
        "artifact_sha256": artifact_hashes, "order": order, "medians": summary, "runs": runs,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("native", help="direct Go executable")
    cli.add_argument("cabi", help="native Rust executable linked to TreeDB C archive")
    cli.add_argument("wasi", help="native Rust executable embedding Wasmtime")
    cli.add_argument("wasm", help="actual Go TreeDB WASI module")
    cli.add_argument("--archive", help="hash of the linked C archive, for provenance")
    cli.add_argument("--count", type=int, default=4096)
    cli.add_argument("--reps", type=int, default=3)
    cli.add_argument("--tmpdir", default=os.environ.get("TMPDIR", "/tmp"))
    print(json.dumps(compare(cli.parse_args()), sort_keys=True, indent=2))
