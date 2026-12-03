#!/usr/bin/env python3
"""Compare PostgreSQL heap and TreeDB FDW with chunked-value CRUD and handoffs."""

import argparse
from contextlib import ExitStack
import csv
import hashlib
import json
import math
import random
import statistics
import time

from support import Cluster, common_args, create_tables, fix_paths


def value(key, revision, length):
    return hashlib.shake_256(f"{key}:{revision}".encode()).hexdigest(length)


def check(db, sql, status, count, *params):
    got = db.query(sql, *params)
    if got != (status, count, []):
        raise RuntimeError(f"{sql}: expected {(status, count)}, got {got[:2]}")


def put(db, table, key, fields, *, insert=False):
    bucket, body = fields
    if insert:
        sql = f"INSERT INTO {table} VALUES ($1::bigint,$2::bigint,decode($3,'hex'))"
        check(db, sql, "INSERT 0 1", 1, key, bucket, body)
    else:
        sql = f"UPDATE {table} SET bucket=$2::bigint,payload=decode($3,'hex') WHERE id=$1::bigint"
        check(db, sql, "UPDATE 1", 1, key, bucket, body)


def expected(state, bucket=None):
    return [(str(k).encode(), str(b).encode(), ("\\x" + p).encode())
            for k, (b, p) in sorted(state.items()) if bucket is None or b == bucket]


def verified(db, table, state, bucket=None):
    query = f"SELECT id,bucket,payload FROM {table}"
    if bucket is None:
        rows = db.query(query + " ORDER BY id")[2]
    else:
        rows = db.query(query + " WHERE bucket=$1::bigint ORDER BY id", bucket)[2]
    oracle = expected(state, bucket)
    if len(rows) != len(oracle):
        raise RuntimeError(f"{table}/{bucket}: row count {len(rows)} != {len(oracle)}")
    digest = hashlib.sha256()
    for got, want in zip(rows, oracle):
        if got != want:
            raise RuntimeError(f"{table}/{bucket} has mismatched bytes or index membership at id {want[0]!r}")
        for field in got:
            digest.update(field + b"\0")
    return digest.hexdigest()


def load(db, table, state):
    for k, fields in state.items():
        if k % 50 == 0:
            check(db, "BEGIN", "BEGIN", 0)
        put(db, table, k, fields, insert=True)
        if k % 50 == 49 or k == len(state) - 1:
            check(db, "COMMIT", "COMMIT", 0)


def lane(cluster, table, size, count, updates, out):
    state = {i: (i % 31, value(i, 0, size)) for i in range(count)}
    rng = random.Random(1967)
    keys = list(range(count))
    samples = []
    with ExitStack() as stack:
        readers = [stack.enter_context(cluster.connection()) for _ in range(2)]
        db = readers[0]
        load(db, table, state)
        verified(db, table, state)
        # Every operation is its own synced SQL acknowledgement. Rotate connections
        # so the FDW cannot retain one backend's native store between transactions.
        for n in range(updates):
            if n % count == 0:
                rng.shuffle(keys)
            key = keys[n % count]
            row = (41 + (key + n) % 47, value(key, n + 1, size))
            start = time.perf_counter_ns()
            put(readers[n % 2], table, key, row)
            elapsed = time.perf_counter_ns() - start
            state[key] = row
            samples.append(elapsed)
            out.writerow((table, size, n, n % 2, key, elapsed))
        # Re-read from the other backend and check every secondary partition.
        final_digest = verified(readers[1], table, state)
        for bucket in range(89):
            verified(readers[1], table, state, bucket)
        # Exercise empty, max-inline, first chunk, full chunk boundaries and shrink.
        key = 0
        boundaries = (0, 1, 486, 487, 488, 499, 500, 501, 986, 987, 988,
                      1522, 1523, 1524, 1535, 1536, 1537, 3058, 3059, 3060,
                      size, 1, size, 0, size)
        for n, length in enumerate(boundaries):
            old, _ = state[key]
            new = 101 + (n % 2)
            row = (new, value(key, updates + n + 1, length))
            put(readers[n % 2], table, key, row)
            state[key] = row
            verified(readers[1 - n % 2], table, state, old)
            verified(readers[1 - n % 2], table, state, new)
            got = readers[1 - n % 2].query(
                f"SELECT payload FROM {table} WHERE id=$1::bigint", key)[2]
            if got != [(("\\x" + row[1]).encode(),)]:
                raise RuntimeError(f"{table}: stale suffix after resize to {length}")
        deleted_bucket, _ = state[key]
        check(readers[0], f"DELETE FROM {table} WHERE id=$1::bigint", "DELETE 1", 1, key)
        del state[key]
        verified(readers[1], table, state, deleted_bucket)
        missing = readers[1].query(f"SELECT payload FROM {table} WHERE id=$1::bigint", key)[2]
        if missing:
            raise RuntimeError(f"{table}: deleted row is still readable")
        state[key] = (deleted_bucket + 1, "")
        put(readers[0], table, key, state[key], insert=True)
        resize_digest = verified(readers[1], table, state)
        verified(readers[1], table, state, deleted_bucket + 1)
    ordered = sorted(samples)
    return {"table": table, "payload_bytes": size, "rows": count, "updates": updates,
            "error_ops": 0, "sync_update_p50_us": statistics.median(ordered) / 1e3,
            "sync_update_p95_us": ordered[math.ceil(.95 * len(ordered)) - 1] / 1e3,
            "sync_update_p99_us": ordered[math.ceil(.99 * len(ordered)) - 1] / 1e3,
            "max_us": ordered[-1] / 1e3, "after_updates_sha256": final_digest,
            "after_resizes_sha256": resize_digest, "resizes_verified": len(boundaries)}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    common_args(p)
    p.add_argument("--rows", type=int, default=300)
    p.add_argument("--updates", type=int, default=420)
    p.add_argument("--sizes", default="1024,4096")
    a = p.parse_args()
    sizes = [int(n) for n in a.sizes.split(",")]
    if (a.ownership != "transaction" or a.rows < 2 or a.updates < a.rows
        or len(set(sizes)) != len(sizes) or any(n < 1 or n > 1 << 20 for n in sizes)):
        p.error("transaction ownership, at least two rows and a handoff update for every row required")
    fix_paths(a)
    results = []
    with (a.output / "latency.csv").open("w", newline="") as raw:
        out = csv.writer(raw)
        out.writerow(("table", "payload_bytes", "op", "client", "id", "latency_ns"))
        for i, size in enumerate(sizes):
            pair = []
            with Cluster(a, f"overflow-{size}") as cluster:
                with cluster.connection() as db:
                    create_tables(db)
                order = ("heap_t", "foreign_t") if i % 2 == 0 else ("foreign_t", "heap_t")
                for table in order:
                    try:
                        result = lane(cluster, table, size, a.rows, a.updates, out)
                    except Exception as error:
                        failure = {"table": table, "payload_bytes": size,
                                   "error": str(error), "error_ops": "at least 1; stopped on failure"}
                        (a.output / "failure.json").write_text(json.dumps(failure, indent=2) + "\n")
                        raise
                    pair.append(result)
                    raw.flush()
                    print(json.dumps(result), flush=True)
            for key in ("after_updates_sha256", "after_resizes_sha256"):
                if pair[0][key] != pair[1][key]:
                    raise RuntimeError(f"{size}-byte lanes disagree in {key}")
            results.extend(pair)
    summary = {"results": results, "ownership": "transaction",
               "scope": "two alternating PostgreSQL clients; sequential synced SQL, not concurrent"}
    (a.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()
