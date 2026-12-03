#!/usr/bin/env python3
"""Matched SQL-latency measurements for PostgreSQL heap and TreeDB FDW."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
import json
import math
import platform
import random
import statistics
import threading
import time

from support import Cluster, common_args, create_tables, fix_paths

TABLES = ("heap_t", "foreign_t")
BASIC_CASES = ("point", "range", "bucket", "update", "batch-update")
CASES = BASIC_CASES + ("mixed", "delete-reinsert")
CHANGING = ("update", "batch-update", "mixed", "delete-reinsert")


def row(k, buckets, revision):
    # Exactly 128 bytes: big-endian key, big-endian revision, then fixed payload bytes.
    payload = f"\\x{k:016x}{revision:016x}" + "61" * 112
    return str(k).encode(), str(k % buckets).encode(), payload.encode()


def seed(db, table, rows, buckets, chunk):
    for lo in range(0, rows, chunk):
        _, got, _ = db.query(
            f"""INSERT INTO {table}
                SELECT i, i % $3::bigint,
                       decode(lpad(to_hex(i),16,'0')||repeat('00',8)||repeat('61',112),'hex')
                FROM generate_series($1::bigint,$2::bigint) AS g(i)""",
            lo, min(rows, lo + chunk) - 1, buckets)
        if got != min(rows - lo, chunk):
            raise RuntimeError(f"seed of {table}: short insert ({got})")


def query_for(table, case):
    cols = f"SELECT id,bucket,payload FROM {table}"
    if case == "point":
        return f"{cols} WHERE id=$1::bigint", (0,)
    if case == "range":
        return f"{cols} WHERE id >= $1::bigint AND id < $2::bigint ORDER BY id", (0, 8)
    if case == "bucket":
        return f"{cols} WHERE bucket=$1::bigint ORDER BY id", (0,)
    update = f"""UPDATE {table}
                 SET payload=decode(lpad(to_hex(id),16,'0')||
                                    lpad(to_hex($2::bigint),16,'0')||
                                    repeat('61',112),'hex')"""
    if case == "update":
        return f"{update} WHERE id=$1::bigint", (0, 1)
    return f"{update} WHERE id >= $1::bigint AND id < $3::bigint", (0, 1, 8)


def verify(db, table, a, state):
    _, _, got = db.query(f"SELECT id,bucket,payload FROM {table} ORDER BY id")
    expected = [row(i, a.buckets, rev) for i, rev in enumerate(state)]
    if got != expected:
        first = next((i for i, pair in enumerate(zip(got, expected)) if pair[0] != pair[1]),
                     min(len(got), len(expected)))
        raise RuntimeError(f"{table} state mismatch at row {first}: "
                           f"actual {got[first:first + 1]!r}, expected {expected[first:first + 1]!r}")


def case_ops(a, case):
    if case == "mixed":
        return a.mixed_ops
    return a.write_ops if case in CHANGING else a.read_ops


def workload(cluster, a, table, case, trial, clients, state, rev_start):
    shape = "point" if case in ("mixed", "delete-reinsert") else case
    sql, _ = query_for(table, shape)
    point, _ = query_for(table, "point")
    update, _ = query_for(table, "update")
    delete = f"DELETE FROM {table} WHERE id=$1::bigint"
    insert = f"INSERT INTO {table} VALUES ($1::bigint,$2::bigint,$3::bytea)"
    ops = case_ops(a, case)
    t_start = [0]
    gate = threading.Barrier(clients + 1,
                             action=lambda: t_start.__setitem__(0, time.perf_counter_ns()),
                             timeout=120)

    def client(i):
        try:
            rng = random.Random(a.seed + 10007 * trial + 97 * i + CASES.index(case) * 41)
            start, end = i * a.rows // clients, (i + 1) * a.rows // clients
            ns_by_op = []
            changes = {}
            key_total = 0
            with cluster.connection() as db:
                current = state
                if a.ownership == "session":
                    # Establish the initial lease before timing, including on write-only cells.
                    _, _, initial = db.query(f"SELECT id,bucket,payload FROM {table} WHERE id=0")
                    if initial != [row(0, a.buckets, state[0])]:
                        raise RuntimeError(f"{table} lease warmup returned unexpected result")
                warmup = a.warmup if case in ("point", "range", "bucket", "mixed") else 0
                for n in range(-warmup, ops):
                    if n == 0:
                        gate.wait()
                    revision = rev_start + i * ops + n
                    request_sql = sql
                    if case == "mixed":
                        k = rng.randrange(start, end)
                        ids = range(k, k + 1)
                        if n >= 0 and rng.randrange(100) >= 95:
                            kind, params, request_sql = "sync-update", (k, revision), update
                        else:
                            kind, params, request_sql = "point-read", (k,), point
                    elif case == "delete-reinsert":
                        k = rng.randrange(start, end)
                        ids = range(k, k + 1)
                        kind = "delete-reinsert"
                        params = k, k % a.buckets, row(k, a.buckets, revision)[2].decode()
                    elif case == "point":
                        k = rng.randrange(a.rows)
                        params, ids = (k,), range(k, k + 1)
                        kind = "point-read"
                    elif case == "range":
                        k = rng.randrange(a.rows - a.range_rows + 1)
                        params = k, k + a.range_rows
                        ids = range(*params)
                        kind = "range-read"
                    elif case == "bucket":
                        k = rng.randrange(a.buckets)
                        params, ids = (k,), range(k, a.rows, a.buckets)
                        kind = "bucket-read"
                    else:
                        row_count = a.batch_rows if case == "batch-update" else 1
                        k = rng.randrange(start, end - row_count + 1)
                        params = (k, revision, k + row_count) if row_count > 1 else (k, revision)
                        ids = range(k, k + row_count)
                        kind = "sync-batch" if row_count > 1 else "sync-update"
                    t0 = time.perf_counter_ns()
                    if kind == "delete-reinsert":
                        receipts = (
                            db.query("BEGIN"),
                            db.query(delete, params[0]),
                            db.query(insert, *params),
                            db.query("COMMIT"),
                        )
                    else:
                        cmd, count, found = db.query(request_sql, *params)
                    elapsed = time.perf_counter_ns() - t0
                    if kind == "delete-reinsert":
                        if receipts != (("BEGIN", 0, []), ("DELETE 1", 1, []),
                                        ("INSERT 0 1", 1, []), ("COMMIT", 0, [])):
                            raise RuntimeError(f"{table} delete-reinsert had unexpected receipts: {receipts!r}")
                        changes[k] = revision
                    elif kind.startswith("sync-"):
                        if count != len(ids) or cmd != f"UPDATE {count}" or found:
                            raise RuntimeError(f"{table} {case} short/incorrect ACK: {cmd} {count}")
                        changes.update(dict.fromkeys(ids, revision))
                    elif found != [row(k, a.buckets, changes.get(k, current[k])) for k in ids]:
                        raise RuntimeError(f"{table} {case} returned unexpected rows for {params!r}")
                    if n >= 0:
                        key_total += len(ids)
                        ns_by_op.append((elapsed, len(ids), kind))
                finished = time.perf_counter_ns()
            return ns_by_op, changes, key_total, finished
        except BaseException:
            gate.abort()
            raise

    with ThreadPoolExecutor(max_workers=clients) as executor:
        futures = [executor.submit(client, i) for i in range(clients)]
        try:
            gate.wait()
            # Take the common timestamp before release (workers might run immediately).
            t0 = t_start[0]
        except threading.BrokenBarrierError:
            for f in futures:
                f.result()
            raise
        results = [f.result() for f in futures]
    wall = max(x[3] for x in results) - t0
    for _, changes, _, _ in results:
        for k, rev in changes.items():
            state[k] = rev
    return [r[0] for r in results], sum(r[2] for r in results), wall


def percentile(samples, fraction):
    return samples[math.ceil(fraction * len(samples)) - 1] / 1e3


def main():
    p = argparse.ArgumentParser(description=__doc__)
    common_args(p)
    p.add_argument("--rows", type=int, default=16384)
    p.add_argument("--buckets", type=int, default=1024)
    p.add_argument("--range-rows", "--read-width", dest="range_rows", type=int, default=16)
    p.add_argument("--batch-rows", "--batch-width", dest="batch_rows", type=int, default=16)
    p.add_argument("--seed-chunk", type=int, default=1024)
    p.add_argument("--warmup", type=int, default=32, help="untimed reads per session in each read cell")
    p.add_argument("--read-ops", type=int, default=1024)
    p.add_argument("--write-ops", type=int, default=256)
    p.add_argument("--mixed-ops", type=int, default=25000, help="per client per mixed 95/5 cell")
    p.add_argument("--trials", type=int, default=3)
    p.add_argument("--clients", default="1,4", help="comma-separated session counts")
    p.add_argument("--cases", default=",".join(BASIC_CASES), help="comma-separated workload subset: " + ",".join(CASES))
    p.add_argument("--seed", type=int, default=97241)
    p.add_argument("--heap-only", action="store_true", help="check harness on PostgreSQL without FDW (not comparative)")
    a = p.parse_args()
    clients_per_trial = [int(x) for x in a.clients.split(",")]
    cases = a.cases.split(",")
    if (min(a.rows, a.buckets, a.range_rows, a.batch_rows, a.read_ops, a.write_ops,
            a.trials, a.seed_chunk, a.mixed_ops, *clients_per_trial) < 1
        or max(a.buckets, a.range_rows, max(clients_per_trial) * a.batch_rows) > a.rows
        or a.batch_rows < 2 or a.warmup < 0
        or not set(cases).issubset(CASES) or len(set(cases)) != len(cases)
        or len(set(clients_per_trial)) != len(clients_per_trial)):
        p.error("invalid fixture dimensions, clients or cases")
    if (3 * a.write_ops + a.mixed_ops) * sum(clients_per_trial) * a.trials >= 2**63 - 1:
        p.error("too many operations for bigint revisions")
    if a.ownership == "session" and not a.heap_only and clients_per_trial != [1]:
        p.error("session ownership permits only --clients 1 for the same TreeDB store")
    fix_paths(a)
    tables = TABLES[:1] if a.heap_only else TABLES
    metadata = {"settings": dict(vars(a), output=str(a.output), work_dir=str(a.work_dir)),
                "host": platform.uname()._asdict(),
                "scope": "private loopback TCP, warm single host; ACK is one SQL statement"}
    state = {table: [0] * a.rows for table in tables}
    summaries = []
    with Cluster(a, "bench") as c, (a.output / "latency.csv").open("w", newline="") as raw:
        csv_out = csv.writer(raw)
        csv_out.writerow(["table", "case", "trial", "clients", "client", "op", "rows", "latency_ns", "op_kind"])
        with c.connection() as db:
            metadata["postgres"] = db.scalar("SELECT version()").decode()
            metadata["durability"] = {
                k: db.scalar(f"SHOW {k}").decode() for k in
                ("synchronous_commit", "fsync", "full_page_writes", "shared_buffers", "synchronous_standby_names")
            }
            create_tables(db, foreign=not a.heap_only, ownership=a.ownership)
            for table in tables:
                seed(db, table, a.rows, a.buckets, a.seed_chunk)
                verify(db, table, a, state[table])
            db.query("ANALYZE heap_t")
            with (a.output / "plans.txt").open("w") as plans:
                for table in tables:
                    for case in cases:
                        if case == "mixed":
                            statements = [query_for(table, shape) for shape in ("point", "update")]
                        elif case == "delete-reinsert":
                            statements = [(f"DELETE FROM {table} WHERE id=$1::bigint", (0,)),
                                          (f"INSERT INTO {table} VALUES ($1::bigint,$2::bigint,$3::bytea)",
                                           (0, 0, row(0, a.buckets, 1)[2].decode()))]
                        else:
                            statements = [query_for(table, case)]
                        for sql, params in statements:
                            print(f"-- {table} / {case}", file=plans)
                            for (line,) in db.query("EXPLAIN (VERBOSE, COSTS OFF) " + sql, *params)[2]:
                                print(line.decode(), file=plans)
        next_rev = 1
        for trial in range(a.trials):
            for clients in clients_per_trial:
                for j, case in enumerate(cases):
                    order = tables if not (j + trial + clients_per_trial.index(clients)) % 2 else tables[::-1]
                    for table in order:
                        try:
                            receipt, rows, ns = workload(c, a, table, case, trial, clients, state[table], next_rev)
                        except Exception as error:
                            failure = {"table": table, "case": case, "trial": trial, "clients": clients,
                                       "error_ops": "at least 1; cell aborted at first observed error",
                                       "error": str(error)}
                            (a.output / "failure.json").write_text(json.dumps(failure, indent=2) + "\n")
                            raise
                        by_kind = {}
                        for client, data in enumerate(receipt):
                            csv_out.writerows((table, case, trial, clients, client, n, touched, nanos, kind)
                                              for n, (nanos, touched, kind) in enumerate(data))
                            for nanos, _, kind in data:
                                by_kind.setdefault(kind, []).append(nanos)
                        raw.flush()
                        samples = sorted(n for values in by_kind.values() for n in values)
                        summary = {"table": table, "case": case, "trial": trial, "clients": clients,
                                   "sample_count": len(samples), "rows": rows,
                                   "wall_seconds": ns / 1e9, "ops_per_second": len(samples) * 1e9 / ns,
                                   "rows_per_second": rows * 1e9 / ns, "median_us": statistics.median(samples) / 1e3,
                                   "p95_us": percentile(samples, .95), "p99_us": percentile(samples, .99),
                                   "p999_us": percentile(samples, .999) if len(samples) >= 1000 else None,
                                   "max_us": samples[-1] / 1e3, "error_ops": 0}
                        if case == "mixed":
                            summary["by_kind"] = {}
                            for kind, values in by_kind.items():
                                values.sort()
                                summary["by_kind"][kind] = {
                                    "sample_count": len(values), "median_us": statistics.median(values) / 1e3,
                                    "p95_us": percentile(values, .95), "p99_us": percentile(values, .99),
                                    "p999_us": percentile(values, .999) if len(values) >= 1000 else None,
                                }
                        with c.connection() as db:
                            verify(db, table, a, state[table])
                        summaries.append(summary)
                        print(json.dumps(summary), flush=True)
                    if case in CHANGING:
                        next_rev += clients * case_ops(a, case)
    metadata["cells"] = summaries
    metadata["tail_note"] = "Nearest-rank sample quantiles. Null p999 is fewer than 1000 per cell; even 1000 is only one observation at the nominal tail."
    metadata["timing_note"] = "Per-operation time includes SQL params/libpq round trip, decoding and sync ACK on writes, but not oracle comparison. Cell wall time includes client-side validation, not lease acquisition or teardown in session mode."
    (a.output / "summary.json").write_text(json.dumps(metadata, indent=2, default=str) + "\n")


if __name__ == "__main__":
    main()
