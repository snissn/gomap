#!/usr/bin/env python3
"""Alternating PostgreSQL heap / old FDW / candidate FDW benchmark."""

import argparse
from contextlib import ExitStack
import csv
import ctypes as ct
import hashlib

import json
import math
import os
from pathlib import Path
import platform
import random
import statistics
import struct
import time
from types import SimpleNamespace

from support import Cluster, PGError, create_tables, fix_paths

SHAPES = ("point", "range", "bucket", "bucket-key-only", "update", "batch-update", "mixed")
SELECT = "SELECT id,bucket,payload FROM {t}"
QUERIES = {
    "point": SELECT + " WHERE id=$1",
    "range": SELECT + " WHERE id >= $1 AND id < $2 ORDER BY id",
    "bucket": SELECT + " WHERE bucket=$1 ORDER BY id",
    "bucket-key-only": "SELECT id,bucket FROM {t} WHERE bucket=$1 ORDER BY id",
    "update": "UPDATE {t} SET payload=$2 WHERE id=$1",
    "batch-update": "UPDATE {t} SET payload=$3 WHERE id >= $1 AND id < $2",
    "verify": SELECT + " WHERE id >= $1 AND id < $2 ORDER BY id",
}
I64 = struct.Struct("!q")
ROW_FIELDS = struct.Struct("!hiqiq")
PG_COMMAND_OK, PG_TUPLES_OK, PG_COPY_IN = 1, 2, 4


class Binary:
    def __init__(self, conn):
        self.conn, self.pq = conn, conn.pq
        ptr, cs, ii = ct.c_void_p, ct.c_char_p, ct.c_int
        sigs = {
            "PQprepare": (ptr, [ptr, cs, cs, ii, ct.POINTER(ct.c_uint)]),
            "PQexecPrepared": (
                ptr,
                [ptr, cs, ii, ct.POINTER(cs), ct.POINTER(ii), ct.POINTER(ii), ii],
            ),
            "PQgetlength": (ii, [ptr, ii, ii]),
            "PQputCopyData": (ii, [ptr, cs, ii]),
            "PQputCopyEnd": (ii, [ptr, cs]),
            "PQexec": (ptr, [ptr, cs]),
        }
        for name, (ret, args) in sigs.items():
            fn = getattr(self.pq, name)
            fn.restype, fn.argtypes = ret, args
        # Other harness calls still need PQgetvalue's independent text wrapper.
        self.value = ct.CFUNCTYPE(ptr, ptr, ii, ii)(
            ct.cast(self.pq.PQgetvalue, ptr).value
        )

    def check(self, result, wanted):
        if not result:
            raise PGError(self.pq.PQerrorMessage(self.conn.raw).decode())
        if self.pq.PQresultStatus(result) != wanted:
            raise PGError(self.pq.PQresultErrorMessage(result).decode())

    def prepare(self, table):
        for name, template in QUERIES.items():
            sql = template.format(t=table).encode()
            types = {
                "point": [20],
                "range": [20, 20],
                "bucket": [20],
                "bucket-key-only": [20],
                "update": [20, 17],
                "batch-update": [20, 20, 17],
                "verify": [20, 20],
            }[name]
            result = self.pq.PQprepare(
                self.conn.raw,
                name.encode(),
                sql,
                len(types),
                (ct.c_uint * len(types))(*types),
            )
            try:
                self.check(result, PG_COMMAND_OK)
            finally:
                if result:
                    self.pq.PQclear(result)

    def timed_execute(self, name, args):
        # Convert client values and bind C pointers before the timed boundary.
        name = name.encode()
        n = len(args)
        values = (ct.c_char_p * n)(*args)
        lengths = (ct.c_int * n)(*map(len, args))
        fmts = (ct.c_int * n)(*([1] * n))
        t = time.perf_counter_ns()
        result = self.pq.PQexecPrepared(
            self.conn.raw, name, n, values, lengths, fmts, 1
        )
        return result, time.perf_counter_ns() - t

    def bytes_at(self, res, row, col):
        if self.pq.PQgetisnull(res, row, col):
            raise ValueError("unexpected SQL NULL")
        return ct.string_at(
            self.value(res, row, col), self.pq.PQgetlength(res, row, col)
        )

    def read(self, name, args, ids, buckets, expected):
        res, elapsed = self.timed_execute(name, args)
        try:
            self.check(res, PG_TUPLES_OK)
            want_fields = 2 if name == "bucket-key-only" else 3
            if self.pq.PQntuples(res) != len(ids) or self.pq.PQnfields(res) != want_fields:
                raise ValueError(
                    f"{name} returned an unexpected row count; params {args!r}"
                )
            for i, k in enumerate(ids):
                if name == "bucket-key-only":
                    want = (k, k % buckets)
                    got = tuple(I64.unpack(self.bytes_at(res, i, j))[0] for j in (0, 1))
                else:
                    want = (k, k % buckets, expected(k))
                    got = (
                        *[I64.unpack(self.bytes_at(res, i, j))[0] for j in (0, 1)],
                        self.bytes_at(res, i, 2),
                    )
                if got != want:
                    raise ValueError(
                        f"{name} returned wrong key/bucket/payload at key {k}"
                    )
        finally:
            if res:
                self.pq.PQclear(res)
        return elapsed

    def update(self, name, args, n):
        res, elapsed = self.timed_execute(name, args)
        try:
            self.check(res, PG_COMMAND_OK)
            if self.pq.PQcmdStatus(res) != f"UPDATE {n}".encode():
                raise ValueError(f"{name} did not update {n} rows")
        finally:
            if res:
                self.pq.PQclear(res)
        return elapsed

    def copy(self, table, row_ids, buckets, payloads):
        packet = bytearray(b"PGCOPY\n\xff\r\n\0" + b"\0" * 8)
        for k in row_ids:
            v = payloads(k)
            packet.extend(ROW_FIELDS.pack(3, 8, k, 8, k % buckets))
            packet.extend(struct.pack("!i", len(v)))
            packet.extend(v)
        packet.extend(b"\xff\xff")
        packet = bytes(packet)
        res = self.pq.PQexec(
            self.conn.raw, f"COPY {table} FROM STDIN (FORMAT binary)".encode()
        )
        try:
            self.check(res, PG_COPY_IN)
        finally:
            if res:
                self.pq.PQclear(res)
        if self.pq.PQputCopyData(self.conn.raw, packet, len(packet)) != 1:
            raise PGError("libpq COPY write failed")
        if self.pq.PQputCopyEnd(self.conn.raw, None) != 1:
            raise PGError("libpq COPY end failed")
        res = self.pq.PQgetResult(self.conn.raw)
        try:
            self.check(res, PG_COMMAND_OK)
            if self.pq.PQcmdStatus(res) != f"COPY {len(row_ids)}".encode():
                raise ValueError("incomplete COPY seed")
        finally:
            if res:
                self.pq.PQclear(res)
        unexpected = self.pq.PQgetResult(self.conn.raw)
        if unexpected:
            self.pq.PQclear(unexpected)
            raise PGError("unexpected extra COPY result")


def initial(k, n, entropy):
    key = I64.pack(k) + b"\0" * 8
    return key + (
        hashlib.shake_256(key + b"seed").digest(n - 16)
        if entropy == "high"
        else b"a" * (n - 16)
    )


def changed(seq, k, n, entropy):
    key = I64.pack(k) + I64.pack(seq)
    return key + (
        hashlib.shake_256(key + b"update").digest(n - 16)
        if entropy == "high"
        else b"a" * (n - 16)
    )


def stats(values):
    values = sorted(values)
    n = len(values)

    def q(p):
        return values[math.ceil(n * p) - 1] / 1000

    return dict(
        count=n,
        p50_us=statistics.median(values) / 1000,
        p95_us=q(0.95),
        p99_us=q(0.99),
        p999_us=q(0.999) if n >= 1000 else None,
    )


def cpu_counters(pid):
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return int(fields[11]), int(fields[12])
    except (OSError, ValueError, IndexError):
        return None


def foot(counters_before, counters_after):
    if counters_before is None or counters_after is None:
        return None
    return [
        (b - a) / os.sysconf("SC_CLK_TCK")
        for a, b in zip(counters_before, counters_after)
    ]


def make_stream(a, trial, case, next_rev):
    rng = random.Random(a.seed + trial * 10007 + SHAPES.index(case) * 271)
    ops = (
        a.mixed_ops
        if case == "mixed"
        else a.write_ops if case in ("update", "batch-update") else a.read_ops
    )
    stream = []
    for i in range(ops):
        kind = case
        if case == "mixed":
            kind = "update" if rng.randrange(100) >= 95 else "point"
        if kind == "point":
            k = rng.randrange(a.rows)
            args, ids = (I64.pack(k),), range(k, k + 1)
        elif kind in ("bucket", "bucket-key-only"):
            k = rng.randrange(a.buckets)
            args, ids = (I64.pack(k),), range(k, a.rows, a.buckets)
        elif kind in ("range", "batch-update"):
            row_count = a.range_rows if kind == "range" else a.batch_rows
            k = rng.randrange(a.rows - row_count + 1)
            args, ids = (I64.pack(k), I64.pack(k + row_count)), range(k, k + row_count)
        elif kind == "update":
            k = rng.randrange(a.rows)
            args, ids = (I64.pack(k),), range(k, k + 1)
        if kind in ("update", "batch-update"):
            args += (changed(next_rev + i, k, a.payload_bytes, a.entropy),)
        stream.append((kind, args, ids))
    rng = random.Random(a.seed + trial * 983 + 7 + SHAPES.index(case))
    warmups = [rng.randrange(a.rows) for _ in range(a.warmup)]
    return warmups, stream


def summary_ratios(cells):
    buckets = {}
    for cell in cells:
        key = (cell["trial"], cell["case"])
        buckets.setdefault(key, {})[cell["lane"]] = cell
    return [
        dict(
            trial=key[0],
            case=key[1],
            candidate_over_baseline=round(
                lanes["candidate"]["ops_per_second"]
                / lanes["baseline"]["ops_per_second"],
                4,
            ),
            candidate_over_heap=round(
                lanes["candidate"]["ops_per_second"] / lanes["heap"]["ops_per_second"],
                4,
            ),
            baseline_over_heap=round(
                lanes["baseline"]["ops_per_second"] / lanes["heap"]["ops_per_second"], 4
            ),
        )
        for key, lanes in sorted(buckets.items())
        if len(lanes) == 3
    ]


def bindir_receipt(bindir, fdw):
    # Locate relocated or system-installed pkglibdir via path first, pg_config
    # second. Build hashes prove an immutable baseline and disambiguate lanes.
    bindir = bindir.resolve(strict=True)
    libraries = {}
    if fdw:
        libdir = bindir.parent / "lib"
        if not (libdir / "treedb_fdw.so").is_file():
            import subprocess

            try:
                libdir = Path(
                    subprocess.check_output(
                        [str(bindir / "pg_config"), "--pkglibdir"], text=True
                    ).strip()
                )
            except (OSError, subprocess.CalledProcessError):
                raise ValueError(f"cannot locate FDW library directory for {bindir}")
        for n in ("treedb_fdw.so", "libtreedb_fdw_go.so"):
            libraries[n] = hashlib.sha256((libdir / n).read_bytes()).hexdigest()
    return dict(
        bindir=str(bindir),
        postgres=hashlib.sha256((bindir / "postgres").read_bytes()).hexdigest(),
        libraries=libraries,
    )


def run(a):
    dirs = {"heap": a.base_pg_bindir, "baseline": a.base_pg_bindir}
    if a.candidate_pg_bindir:
        dirs["candidate"] = a.candidate_pg_bindir
    lanes = {lane: bindir_receipt(path, lane != "heap") for lane, path in dirs.items()}
    if len({m["postgres"] for m in lanes.values()}) != 1:
        raise ValueError("all lanes must use the exact same PostgreSQL executable")
    if (
        a.candidate_pg_bindir
        and lanes["candidate"]["libraries"] == lanes["baseline"]["libraries"]
    ):
        raise ValueError("candidate FDW libraries match baseline")
    config = dict(vars(a))
    report = dict(
        settings=config,
        lanes=lanes,
        host=platform.uname()._asdict(),
        measurements=[],
        timing="prepared binary bind through libpq return/durable ACK; client extracts and verifies afterward. "
        "Wall includes parameter setup and oracle work; setup/verify/warmup excluded. "
        "UPDATE changes payload only; batch shares one uniform payload in one durable transaction.",
    )
    tables = {lane: "heap_t" if lane == "heap" else "foreign_t" for lane in dirs}
    orders = (
        [(0, 1, 2), (1, 2, 0), (2, 0, 1), (2, 1, 0), (0, 2, 1), (1, 0, 2)]
        if len(dirs) == 3
        else [(0, 1), (1, 0)]
    )
    named = tuple(dirs)
    case_names = a.cases.split(",")
    next_rev = 1
    seed_chunk = min(a.seed_chunk, max(1, 128 * 1024 // a.payload_bytes))

    def initial_for(k):
        return initial(k, a.payload_bytes, a.entropy)

    with (a.output / "latency.csv").open("w", newline="") as raw, (
        a.output / "plans.txt"
    ).open("w") as plans:
        csv_out = csv.writer(raw)
        csv_out.writerow(
            ["lane", "case", "trial", "index", "kind", "nrows", "latency_ns"]
        )
        for trial in range(a.trials):
            with ExitStack() as cleanup:
                # One long-lived backend and independent fresh data per lane and repetition.
                clients, expected, pids = {}, {}, {}
                for lane, bindir in dirs.items():
                    table = tables[lane]
                    pa = SimpleNamespace(
                        work_dir=a.work_dir,
                        output=a.output,
                        pg_bindir=bindir,
                        pg_sharedir=None,
                        ownership="session",
                    )
                    cluster = cleanup.enter_context(Cluster(pa, f"{trial}-{lane}"))
                    db = cleanup.enter_context(cluster.connection())
                    create_tables(
                        db,
                        native=lane == "heap",
                        foreign=lane != "heap",
                        ownership="session",
                    )
                    tags = (
                        "synchronous_commit",
                        "fsync",
                        "full_page_writes",
                        "shared_buffers",
                    )
                    lanes[lane]["settings"] = {
                        tag: db.scalar("SHOW " + tag).decode() for tag in tags
                    }
                    b = Binary(db)
                    for lo in range(0, a.rows, seed_chunk):
                        ids = range(lo, min(a.rows, lo + seed_chunk))
                        b.copy(table, ids, a.buckets, initial_for)
                    if lane == "heap":
                        db.query("ANALYZE heap_t")
                    db.query("SET plan_cache_mode=force_generic_plan")
                    b.prepare(table)
                    for name in sorted(set(case_names + ["point", "update"])):
                        if name not in QUERIES:
                            continue
                        param = {
                            "point": "1",
                            "range": "1,17",
                            "bucket": "5",
                            "bucket-key-only": "5",
                            "update": "1,'a'",
                            "batch-update": "1,17,'a'",
                        }[name]
                        print(f"-- trial={trial} lane={lane} case={name}", file=plans)
                        for (line,) in db.query(
                            f'EXPLAIN (COSTS OFF) EXECUTE "{name}"({param})'
                        )[2]:
                            print(line.decode(), file=plans)
                    clients[lane], expected[lane], pids[lane] = (
                        b,
                        {},
                        int(db.scalar("SELECT pg_backend_pid()")),
                    )
                for i, case in enumerate(case_names):
                    warmups, stream = make_stream(a, trial, case, next_rev)
                    index = (
                        ((trial + i) % 3 + 3 * ((trial // 3) % 2))
                        if len(dirs) == 3
                        else ((trial + i) % 2)
                    )
                    order = orders[index]
                    workload_hash = hashlib.sha256()
                    for kind, args, _ in stream:
                        workload_hash.update(kind.encode() + b"\0")
                        for arg in args:
                            workload_hash.update(struct.pack("!I", len(arg)))
                            workload_hash.update(arg)
                    schedule_id = workload_hash.hexdigest()
                    for l in order:
                        lane = named[l]
                        b, state, pid = clients[lane], expected[lane], pids[lane]

                        def oracle(k):
                            old = state.get(k)
                            return initial_for(k) if old is None else old

                        for key in warmups:
                            b.read(
                                "point",
                                (I64.pack(key),),
                                range(key, key + 1),
                                a.buckets,
                                oracle,
                            )
                        measurements = []
                        before = cpu_counters(pid)
                        wall_start, client_cpu = (
                            time.perf_counter_ns(),
                            time.process_time_ns(),
                        )
                        for kind, args, ids in stream:
                            if kind in ("update", "batch-update"):
                                elapsed = b.update(kind, args, len(ids))
                                payload = args[-1]
                                for key in ids:
                                    state[key] = payload
                            else:
                                elapsed = b.read(kind, args, ids, a.buckets, oracle)
                            measurements.append((kind, len(ids), elapsed))
                        wall = time.perf_counter_ns() - wall_start
                        cpu_used = time.process_time_ns() - client_cpu
                        cpus = foot(before, cpu_counters(pid))
                        groups = {}
                        for n, (kind, rows, elapsed) in enumerate(measurements):
                            groups.setdefault(kind, []).append(elapsed)
                            csv_out.writerow(
                                (lane, case, trial, n, kind, rows, elapsed)
                            )
                        raw.flush()
                        cell = dict(
                            lane=lane,
                            trial=trial,
                            case=case,
                            round_order=[named[x] for x in order],
                            schedule_sha256=schedule_id,
                            wall_seconds=wall / 1e9,
                            ops_per_second=1e9 * len(measurements) / wall,
                            client_cpu_seconds=cpu_used / 1e9,
                            backend_cpu_seconds_user_system=cpus,
                            by_kind={k: stats(v) for k, v in groups.items()},
                        )
                        for lo in range(0, a.rows, seed_chunk):
                            ids = range(lo, min(a.rows, lo + seed_chunk))
                            b.read(
                                "verify",
                                (I64.pack(lo), I64.pack(ids.stop)),
                                ids,
                                a.buckets,
                                oracle,
                            )
                        cell["verified_rows"] = a.rows
                        report["measurements"].append(cell)
                        print(json.dumps(cell), flush=True)
                    next_rev += len(stream)
    report["paired_ratios"] = summary_ratios(report["measurements"])
    (a.output / "summary.json").write_text(
        json.dumps(report, indent=2, default=str) + "\n"
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--base-pg-bindir", required=True, type=Path)
    p.add_argument("--candidate-pg-bindir", type=Path)
    p.add_argument("--work-dir", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--rows", type=int, default=50000)
    p.add_argument("--buckets", type=int, default=1024)
    p.add_argument("--payload-bytes", type=int, default=128)
    p.add_argument("--entropy", choices=("high", "repeat"), default="high")
    p.add_argument("--trials", type=int, default=3)
    p.add_argument("--read-ops", type=int, default=5000)
    p.add_argument("--write-ops", type=int, default=2000)
    p.add_argument("--mixed-ops", type=int, default=25000)
    p.add_argument("--range-rows", "--range-width", dest="range_rows", type=int, default=16)
    p.add_argument("--batch-rows", "--batch-width", dest="batch_rows", type=int, default=16)
    p.add_argument("--warmup", type=int, default=150)
    p.add_argument("--seed", type=int, default=97241)
    p.add_argument("--seed-chunk", type=int, default=1024)
    p.add_argument("--cases", default="mixed,point,range,update")
    a = p.parse_args()
    cases = a.cases.split(",")
    if (
        min(
            a.rows,
            a.buckets,
            a.trials,
            a.read_ops,
            a.write_ops,
            a.mixed_ops,
            a.range_rows,
            a.batch_rows,
            a.seed_chunk,
        )
        < 1
        or max(a.buckets, a.range_rows, a.batch_rows) > a.rows
        or a.warmup < 0
        or not 16 <= a.payload_bytes <= 1024 * 1024
        or not set(cases).issubset(SHAPES)
        or len(cases) != len(set(cases))
    ):
        p.error("invalid benchmark dimensions or repeated/unrecognized SQL shape")
    fix_paths(a)
    run(a)


if __name__ == "__main__":
    main()
