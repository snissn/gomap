#!/usr/bin/env python3
"""Verify committed, rolled-back and interrupted writes across private PG crash recovery."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import time

from bench_compare import Binary
from support import Cluster, PGError, common_args, create_tables, fix_paths


def payload(i, rev, size=128):
    if size == 128:
        return f"{i:016x}{rev:016x}" + "61" * 112
    return hashlib.shake_256(f"{i}:{rev}".encode()).hexdigest(size)


def expected_rows(state, bucket=None):
    return [(str(i).encode(), str(b).encode(), ("\\x" + v).encode())
            for i, (b, v) in sorted(state.items()) if bucket is None or b == bucket]


def digest(state):
    rows = [(i, *fields) for i, fields in sorted(state.items())]
    return hashlib.sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()


class Oracle:
    """Written by the supervising process, not PostgreSQL nor its storage engine."""

    def __init__(self, path):
        self.file = path.open("x")
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def event(self, lane, case, **fields):
        print(json.dumps({"lane": lane, "case": case, "wall_time_ns": time.time_ns(), **fields}),
              file=self.file, flush=True)
        os.fsync(self.file.fileno())


def verify(db, table, state, *, check_buckets=True):
    actual = db.query(f"SELECT id,bucket,payload FROM {table} ORDER BY id")[2]
    if actual != expected_rows(state):
        raise RuntimeError(f"{table} actual rows differ from expected complete state: {actual!r}")
    if check_buckets:
        for bucket in {b for b, _ in state.values()} | {0, 1, 2, 3, 4, 8, 99}:
            found = db.query(f"SELECT id,bucket,payload FROM {table} WHERE bucket=$1::bigint ORDER BY id",
                             bucket)[2]
            if found != expected_rows(state, bucket):
                raise RuntimeError(f"{table} secondary bucket {bucket} differs: {found!r}")


def insert(db, table, row):
    i, b, v = row
    got = db.query(f"INSERT INTO {table} (id,bucket,payload) VALUES "
                   "($1::bigint,$2::bigint,decode($3,'hex'))", i, b, v)
    if got != ("INSERT 0 1", 1, []):
        raise RuntimeError(f"short insert receipt: {got!r}")


def insert_group(db, table, state, start, size, n, rev, mode):
    # Statement success inside BEGIN does not acknowledge durable COMMIT.
    ids = range(start, start + n)
    if any(k in state for k in ids):
        raise ValueError("bulk insert overlaps the independent oracle")
    values = {k: payload(k, rev, size) for k in ids}
    if mode == "copy":
        Binary(db).copy(table, ids, 7, lambda k: bytes.fromhex(values[k]))
    else:
        # Fixture-only SQL numbers and generated hex, never external text.
        sql = ",".join(f"({k},{k % 7},decode('{values[k]}','hex'))" for k in ids)
        expect(db, f"INSERT INTO {table} VALUES {sql}", f"INSERT 0 {n}", n)
    state.update({k: (k % 7, v) for k, v in values.items()})


def expect(db, sql, cmd, count, *params):
    got = db.query(sql, *params)
    if got != (cmd, count, []):
        raise RuntimeError(f"{sql!r}: unexpected server receipt {got!r}")


def mutate(db, table, state, rev, remove, add, insert_size=128, update_size=128):
    state = state.copy()
    bucket = rev % 7
    expect(db, f"UPDATE {table} SET bucket=$2::bigint,payload=decode($3,'hex') WHERE id=$1::bigint",
           "UPDATE 1", 1, 1, bucket, payload(1, rev, update_size))
    state[1] = bucket, payload(1, rev, update_size)
    if remove not in state or add in state:
        raise RuntimeError("invalid harness transition")
    expect(db, f"DELETE FROM {table} WHERE id=$1::bigint", "DELETE 1", 1, remove)
    del state[remove]
    insert(db, table, (add, bucket, payload(add, rev, insert_size)))
    state[add] = bucket, payload(add, rev, insert_size)
    return state


def kill_backend(cluster, db, *, race=False, delay_ms=0):
    # The API never accepts a DSN, shared data path, explicit PID or remote host.
    if db.scalar("SHOW data_directory") != os.fsencode(cluster.data):
        raise RuntimeError("refusing to signal anything outside the new disposable cluster")
    pid = int(db.scalar("SELECT pg_backend_pid()"))
    if pid <= 1 or pid == cluster.postmaster():
        raise RuntimeError("refusing to signal a non-backend process")
    procfd = os.pidfd_open(pid)
    log_offset = cluster.log.stat().st_size
    try:
        status = Path(f"/proc/{pid}/status").read_text()
        parent = next(line for line in status.splitlines() if line.startswith("PPid:"))
        if int(parent.split()[1]) != cluster.postmaster():
            raise RuntimeError(f"refusing to signal backend {pid} outside this private postmaster")
        if race:
            db.send_commit()
            if delay_ms:
                time.sleep(delay_ms / 1000)
        signal.pidfd_send_signal(procfd, signal.SIGKILL)
    finally:
        os.close(procfd)
    acked = db.commit_received() if race else False
    db.close()
    return pid, log_offset, acked


def run_lane(a, oracle, label):
    table = {"heap": "heap_t", "fdw": "foreign_t"}[label]
    with Cluster(a, f"crash-{label}") as c:
        oracle.event(label, "private-cluster", ownership=a.ownership,
                     payload_bytes=a.payload_bytes,
                     commands="fsync=on synchronous_commit=on full_page_writes=on",
                     signals="Linux pidfd SIGKILL of verified private backend only")
        baseline = {i: (i % 4, payload(i, 0, a.payload_bytes)) for i in range(1, 9)}
        shrunk = a.payload_bytes if a.payload_bytes == 128 else min(488, a.payload_bytes // 2)
        grown = a.payload_bytes
        with c.connection() as db:
            create_tables(db, native=label == "heap", foreign=label == "fdw", ownership=a.ownership)
            expect(db, "BEGIN", "BEGIN", 0)
            for i, (b, v) in baseline.items():
                insert(db, table, (i, b, v))
            expect(db, "COMMIT", "COMMIT", 0)
            oracle.event(label, "baseline-commit-ack", expected_sha256=digest(baseline))
            expect(db, "BEGIN", "BEGIN", 0)
            aborted = mutate(db, table, baseline, 8, 2, 9, a.payload_bytes, shrunk)
            verify(db, table, aborted)
            expect(db, "ROLLBACK", "ROLLBACK", 0)
            oracle.event(label, "rollback-ack", expected_sha256=digest(baseline))
            verify(db, table, baseline)
            expect(db, "BEGIN", "BEGIN", 0)
            committed = mutate(db, table, baseline, 11, 2, 9, a.payload_bytes, shrunk)
            if a.group_rows:
                insert_group(db, table, committed, 1000, a.payload_bytes, a.group_rows, 11, a.bulk_mode)
            verify(db, table, committed)
            expect(db, "COMMIT", "COMMIT", 0)
            oracle.event(label, "durable-commit-ack", expected_sha256=digest(committed))
            pid, off, _ = kill_backend(c, db)
        oracle.event(label, "killed-after-commit-ack", pid=pid)
        c.recovery(pid, off)
        with c.connection() as db:
            verify(db, table, committed)
            oracle.event(label, "verified-after-commit-kill", expected_sha256=digest(committed))
            expect(db, "BEGIN", "BEGIN", 0)
            pending = mutate(db, table, committed, 12, 3, 10, a.payload_bytes, grown)
            if a.group_rows:
                insert_group(db, table, pending, 2000, a.payload_bytes, a.group_rows, 12, a.bulk_mode)
            verify(db, table, pending)
            oracle.event(label, "statements-acknowledged-no-commit-sent",
                         proposed_sha256=digest(pending), expected_sha256=digest(committed))
            pid, off, _ = kill_backend(c, db)
        oracle.event(label, "killed-before-commit", pid=pid)
        c.recovery(pid, off)
        with c.connection() as db:
            verify(db, table, committed)
        oracle.event(label, "verified-after-open-transaction-kill", expected_sha256=digest(committed))

        # A client may not know the outcome after sending COMMIT and losing the connection.
        # Check all/none, not an assertion that lack of a client ACK implies rollback.
        removed_key = 4
        for i in range(a.commit_races):
            add = 100 + i
            with c.connection() as db:
                expect(db, "BEGIN", "BEGIN", 0)
                proposed = mutate(db, table, committed, 20 + i, removed_key, add,
                                  a.payload_bytes, grown if i % 2 == 0 else shrunk)
                if a.group_rows:
                    insert_group(db, table, proposed, 3000 + (a.group_rows + 10)*i,
                                 a.payload_bytes, a.group_rows, 20+i, a.bulk_mode)
                verify(db, table, proposed)
                delay = a.race_delays[i % len(a.race_delays)]
                oracle.event(label, "about-to-send-commit", iteration=i, delay_ms=delay,
                             old_sha256=digest(committed), proposed_sha256=digest(proposed))
                pid, off, acked = kill_backend(c, db, race=True, delay_ms=delay)
            oracle.event(label, "killed-around-commit", iteration=i, pid=pid, commit_ack=acked)
            c.recovery(pid, off)
            with c.connection() as db:
                actual = db.query(f"SELECT id,bucket,payload FROM {table} ORDER BY id")[2]
                if not acked and actual == expected_rows(committed):
                    outcome = "none"
                elif actual == expected_rows(proposed):
                    outcome = "all"
                    committed, removed_key = proposed, add
                else:
                    raise RuntimeError(f"{label} crash violated atomicity/ACK (i={i}, ack={acked}): {actual!r}")
                verify(db, table, committed)
            oracle.event(label, "verified-commit-race", iteration=i, outcome=outcome,
                         commit_ack=acked, observed_sha256=digest(committed))
        return {"lane": label, "passed": True, "forced_kills": 2 + a.commit_races,
                "ambiguous_commit_trials": a.commit_races, "final_sha256": digest(committed)}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    common_args(p)
    p.add_argument("--lanes", choices=("both", "heap", "fdw"), default="both")
    p.add_argument("--payload-bytes", type=int, default=128,
                   help="baseline/insert payload; larger values are shrunk and grown in transactions")
    p.add_argument("--group-rows", type=int, default=0,
                   help="add a multi-row insert operation to each crashed transaction")
    p.add_argument("--bulk-mode", choices=("copy", "insert"), default="copy",
                   help="binary COPY vs multi-row INSERT when --group-rows is set")
    p.add_argument("--commit-races", type=int, default=3)
    p.add_argument("--race-delays-ms", default="0,0.25,2")
    a = p.parse_args()
    if not 1 <= a.payload_bytes <= 1 << 20:
        p.error("payload size must be 1..1048576 bytes")
    if not 0 <= a.group_rows <= 2048:
        p.error("bulk row count must be within 0..2048")
    a.race_delays = [float(x) for x in a.race_delays_ms.split(",")]
    if a.commit_races < 0 or any(not 0.0 <= f <= 100 for f in a.race_delays):
        p.error("non-negative race count and delays up to 100 ms required")
    if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
        p.error("Linux pidfd APIs are required; this test has no generic-kill fallback")
    fix_paths(a)
    oracle = Oracle(a.output / "ack-oracle.jsonl")
    try:
        results = [run_lane(a, oracle, lane)
                   for lane in (("heap", "fdw") if a.lanes == "both" else (a.lanes,))]
    finally:
        oracle.file.close()
    summary = {"ownership": a.ownership, "payload_bytes": a.payload_bytes,
               "group_rows_per_trial": a.group_rows, "bulk_mode": a.bulk_mode, "results": results,
               "scope": "private backend process failure and PostgreSQL crash recovery; not power-loss"}
    (a.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
