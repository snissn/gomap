#!/usr/bin/env python3
"""Repeatable Linux storage and resident-memory observations on two separate PG clusters."""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "tests"))
from support import Cluster, common_args, create_tables, fix_paths


def allocated(root):
    return sum(p.stat().st_blocks * 512 for p in root.rglob("*") if p.is_file())


def resident(pid):
    keys = {"Pss", "Rss", "Private_Clean", "Private_Dirty"}
    lines = Path(f"/proc/{pid}/smaps_rollup").read_text().splitlines()
    return {
        s.split(":")[0]: int(s.split()[1]) * 1024
        for s in lines
        if s.split(":")[0] in keys
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    common_args(parser)
    parser.add_argument("--rows", type=int, default=65536)
    a = parser.parse_args()
    if a.rows < 2048:
        parser.error("--rows must be at least 2048")
    fix_paths(a)
    report = {}
    for lane, table in [("heap", "heap_t"), ("fdw", "foreign_t")]:
        with Cluster(a, "footprint-" + lane) as c:
            with c.connection() as admin:
                create_tables(
                    admin,
                    native=lane == "heap",
                    foreign=lane == "fdw",
                    ownership="session",
                )
                admin.query("CHECKPOINT")
                before = allocated(c.data)
            with c.connection() as w:
                t = time.monotonic()
                for start in range(0, a.rows, 1024):
                    # 128 deterministic, mostly incompressible bytes with identical seeds.
                    w.query(
                        f"INSERT INTO {table} SELECT i,i%1024,decode("
                        + "||".join(f"md5(i::text||'/{j}')" for j in range(8))
                        + ",'hex') FROM generate_series($1::bigint,$2::bigint) i",
                        start,
                        min(a.rows, start + 1024) - 1,
                    )
                insert_s = time.monotonic() - t
            # Wait for the writer to exit so any TreeDB close/flush finishes.
            time.sleep(0.2)
            with c.connection() as db:
                pid = int(db.scalar("SELECT pg_backend_pid()"))
                base = resident(pid)
                row = db.query(
                    f"SELECT count(*),sum(octet_length(payload)),sum(id),sum(bucket) FROM {table}"
                )[2][0]
                post = resident(pid)
                if tuple(map(int, row[:3])) != (
                    a.rows,
                    128 * a.rows,
                    a.rows * (a.rows - 1) // 2,
                ):
                    raise RuntimeError("incorrect scan coverage")
                pg_bytes = (
                    int(db.scalar("SELECT pg_total_relation_size('heap_t')"))
                    if lane == "heap"
                    else None
                )
            time.sleep(0.2)
            with c.connection() as admin:
                admin.query("CHECKPOINT")
                active = int(
                    admin.scalar(
                        "SELECT oid FROM pg_database WHERE datname=current_database()"
                    )
                )
            measure = {
                "rows": a.rows,
                "payload_bytes": 128 * a.rows,
                "load_seconds": insert_s,
                "pgdata_delta_allocated_after_close_and_checkpoint": allocated(c.data)
                - before,
                "postgres_heap_toast_and_indexes_bytes": pg_bytes,
                "backend_memory_before_open": base,
                "backend_memory_after_full_scan": post,
                "sql_coverage": list(map(int, row)),
            }
            if lane == "fdw":
                store = c.data / f"treedb_fdw_{active}_bench"
                measure["store_allocated_bytes"] = allocated(store)
                measure["store_allocated_by_top_level"] = {
                    p.name: allocated(p) if p.is_dir() else p.stat().st_blocks * 512
                    for p in store.iterdir()
                }
            report[lane] = measure
    report["scope"] = (
        "Allocated bytes use st_blocks after close, not apparent lengths. PG relation size excludes PG WAL; full PGDATA deltas include WAL segment growth in both lanes. "
        "Memory is one warm backend's Linux PSS/RSS, not whole-server memory or page cache. Seeded format/workload only; no engine-wide ratios."
    )
    (a.output / "footprint.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
