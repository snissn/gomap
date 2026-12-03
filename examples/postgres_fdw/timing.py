#!/usr/bin/env python3
"""Attribute single-row, durable autocommit latency to the native FDW phases."""
import argparse
import json
import re
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "tests"))
from support import Cluster, common_args, fix_paths, create_tables


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    common_args(parser)
    parser.add_argument("--samples", type=int, default=80)
    a = parser.parse_args()
    fix_paths(a)
    report = {}
    for ownership in ("transaction", "session"):
        with Cluster(a, "timing-" + ownership) as cluster, cluster.connection() as conn:
            create_tables(conn, native=False, foreign=True, ownership=ownership)
            conn.query(
                "INSERT INTO foreign_t VALUES (1,5,decode(repeat('0021',64),'hex'))"
            )
            for kind, sql in [
                ("point", "SELECT payload FROM foreign_t WHERE id=1"),
                (
                    "update",
                    "UPDATE foreign_t SET payload=decode(repeat('ff21',64),'hex') WHERE id=1",
                ),
            ]:
                conn.query("SET treedb_fdw.log_timing=on")
                offset = cluster.log.stat().st_size
                elapsed = []
                for _ in range(a.samples):
                    start = time.perf_counter_ns()
                    conn.query(sql)
                    elapsed.append(time.perf_counter_ns() - start)
                conn.query("SET treedb_fdw.log_timing=off")
                match = (
                    r"timing_ns open=(\d+) begin=(\d+) body=(\d+) end=(\d+) close=(\d+)"
                )
                for _ in range(30):
                    with cluster.log.open("rb") as f:
                        f.seek(offset)
                        raw = f.read()
                    timings = [
                        list(map(int, m))
                        for m in re.findall(match, raw.decode(errors="replace"))
                    ]
                    if len(timings) == a.samples:
                        break
                    time.sleep(0.05)
                assert len(timings) == a.samples, (len(timings), a.samples)
                phases = ["open", "begin", "body", "end", "close"]
                data = {
                    p: statistics.median(t[i] for t in timings) / 1e3
                    for i, p in enumerate(phases)
                }
                data["client"] = statistics.median(elapsed) / 1e3
                data["samples"] = len(elapsed)
                report[ownership + "_" + kind] = data
    out = a.output / "timing.json"
    out.write_text(json.dumps(report, indent=2) + "\n")
    print(out.read_text())


if __name__ == "__main__":
    main()
