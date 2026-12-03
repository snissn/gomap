#!/usr/bin/env python3
"""Paired SQL boundary controls: sql_echo vs ffi_noop vs treedb_fdw vs pg_heap."""

import argparse
import ctypes as ct
import json
from pathlib import Path
import random
import struct
import time

from bench_compare import Binary, I64, PG_COMMAND_OK, PG_TUPLES_OK, initial, stats
from support import Cluster, common_args, create_tables, fix_paths

I32 = struct.Struct("!i")


def prepare_one(b, name, sql, types):
    res = b.pq.PQprepare(
        b.conn.raw,
        name.encode(),
        sql.encode(),
        len(types),
        (ct.c_uint * len(types))(*types),
    )
    try:
        b.check(res, PG_COMMAND_OK)
    finally:
        if res:
            b.pq.PQclear(res)


def run_lane(b, name, calls, expect_len):
    latencies = []
    wall0 = time.perf_counter_ns()
    for args in calls:
        res, elapsed = b.timed_execute(name, args)
        try:
            b.check(res, PG_TUPLES_OK)
            if b.pq.PQntuples(res) != 1 or b.pq.PQnfields(res) != 3:
                raise ValueError(f"{name}: unexpected tuple shape")
            if b.pq.PQgetlength(res, 0, 2) != expect_len:
                raise ValueError(f"{name}: unexpected payload length")
        finally:
            if res:
                b.pq.PQclear(res)
        latencies.append(elapsed)
    wall = time.perf_counter_ns() - wall0
    out = stats(latencies)
    out["wall_seconds"] = wall / 1e9
    out["ops_per_second"] = 1e9 * len(calls) / wall
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    common_args(p)
    p.add_argument("--rows", type=int, default=4096)
    p.add_argument("--buckets", type=int, default=64)
    p.add_argument("--payload-bytes", type=int, default=128)
    p.add_argument("--ops", type=int, default=2000)
    p.add_argument("--warmup", type=int, default=150)
    p.add_argument("--trials", type=int, default=3)
    p.add_argument("--seed", type=int, default=97241)
    a = p.parse_args()
    a.ownership = "session"
    fix_paths(a)

    report = {"settings": dict(vars(a)), "trials": []}
    with Cluster(a, "controls") as cluster, cluster.connection() as db:
        create_tables(db, native=True, foreign=True, ownership="session")
        b = Binary(db)
        payload_for = lambda k: initial(k, a.payload_bytes, "high")
        chunk = min(1024, max(1, 128 * 1024 // a.payload_bytes))
        for table in ("heap_t", "foreign_t"):
            for lo in range(0, a.rows, chunk):
                b.copy(table, range(lo, min(a.rows, lo + chunk)), a.buckets, payload_for)
        db.query("ANALYZE heap_t")
        db.query("SET plan_cache_mode=force_generic_plan")

        prepare_one(b, "sql_echo", "SELECT $1::bigint, $2::bigint, $3::bytea", [20, 20, 17])
        prepare_one(
            b,
            "ffi_noop",
            "SELECT $1::bigint, $2::bigint, treedb_fdw_ffi_probe($1::bigint, $3::integer)",
            [20, 20, 23],
        )
        prepare_one(b, "treedb_fdw", "SELECT id,bucket,payload FROM foreign_t WHERE id=$1", [20])
        prepare_one(b, "pg_heap", "SELECT id,bucket,payload FROM heap_t WHERE id=$1", [20])

        lanes = ("sql_echo", "ffi_noop", "treedb_fdw", "pg_heap")
        sample_payload = payload_for(0)
        packed_len = I32.pack(a.payload_bytes)
        for trial in range(a.trials):
            rng = random.Random(a.seed + trial * 10007)
            keys = [rng.randrange(a.rows) for _ in range(a.warmup + a.ops)]
            warm_keys, run_keys = keys[: a.warmup], keys[a.warmup :]
            order = lanes[trial % len(lanes) :] + lanes[: trial % len(lanes)]
            trial_res = {"trial": trial, "order": list(order), "lanes": {}}
            for lane in order:
                def build_calls(ks):
                    if lane == "sql_echo":
                        return [(I64.pack(k), I64.pack(k % a.buckets), sample_payload) for k in ks]
                    if lane == "ffi_noop":
                        return [(I64.pack(k), I64.pack(k % a.buckets), packed_len) for k in ks]
                    return [(I64.pack(k),) for k in ks]

                run_lane(b, lane, build_calls(warm_keys), a.payload_bytes)
                trial_res["lanes"][lane] = run_lane(b, lane, build_calls(run_keys), a.payload_bytes)
            report["trials"].append(trial_res)
            print(json.dumps(trial_res), flush=True)

    (a.output / "controls.json").write_text(json.dumps(report, indent=2, default=str) + "\n")


if __name__ == "__main__":
    main()
