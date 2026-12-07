#!/usr/bin/env python3
"""Head-to-head multi-engine SQL benchmark: TreeDB native SQL vs PostgreSQL 17 + pgvector.

Benchmarks:
1. HTAP (`htap_events`):
   - TreeDB `ENGINE = hybrid WITH (columns = 'dept,amount')` (columnar sidecar GROUP BY + row-primary point lookup)
   - PostgreSQL 17 heap + PK B-Tree (`fsync=on, synchronous_commit=on`)
2. Vector ANN (`vec_items`, 128d cosine):
   - TreeDB `ENGINE = vector` + `REINDEX TABLE vec_items` + `VECTOR_DISTANCE`
   - PostgreSQL 17 + `pgvector` HNSW cosine index (`USING hnsw (emb vector_cosine_ops)`)
     (gracefully emits `pgvector_available: false` if `pgvector` is not installed).

Emits structured JSONL records and a Markdown comparison table.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

HARNESS_DIR = Path(__file__).resolve().parent
FDW_DIR = HARNESS_DIR.parent
REPO_ROOT = FDW_DIR.parents[1]

sys.path.insert(0, str(HARNESS_DIR))
from pg_support import Cluster, PGError  # noqa: E402


def percentile(samples: list[float], q: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    idx = max(0, min(len(ordered) - 1, math.ceil(len(ordered) * q) - 1))
    return ordered[idx]


def round1(v: float) -> float:
    return round(v, 1)


def round2(v: float) -> float:
    return round(v, 2)


def make_unit_vec_literal(seed: int, dim: int = 128) -> str:
    rng = random.Random(seed)
    vals = [rng.random() * 2.0 - 1.0 for _ in range(dim)]
    norm = math.sqrt(sum(x * x for x in vals)) or 1.0
    inv = 1.0 / norm
    return "[" + ",".join(f"{x * inv:.6f}" for x in vals) + "]"


def build_native_sql_bench(out_dir: Path) -> Path:
    bin_path = out_dir / "native-sql-bench"
    cmd = ["go", "build", "-mod=mod", "-o", str(bin_path), "."]
    res = subprocess.run(
        cmd,
        cwd=str(FDW_DIR / "native_sql_bench"),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    if res.returncode != 0:
        raise RuntimeError(f"go build native_sql_bench failed:\n{res.stdout}")
    return bin_path


def run_treedb_multi_engine(native_bin: Path, rows: int, vec_rows: int) -> dict[str, dict]:
    cmd = [
        str(native_bin),
        "--multi-engine",
        "--rows",
        str(rows),
        "--vec-rows",
        str(vec_rows),
    ]
    res = subprocess.run(
        cmd,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if res.returncode != 0:
        raise RuntimeError(
            f"native-sql-bench failed (rc={res.returncode}):\n{res.stderr}\n{res.stdout}"
        )
    parsed: dict[str, dict] = {}
    for line in res.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        rec = json.loads(line)
        op = rec.get("op")
        if op:
            parsed[op] = rec
    return parsed


def resolve_pg_paths(pg_prefix: str | None, pg_bindir: str | None) -> tuple[str | None, str | None]:
    bindir = pg_bindir
    sharedir = None
    if pg_prefix:
        prefix = Path(pg_prefix).resolve()
        if bindir is None:
            if (prefix / "usr" / "lib" / "postgresql" / "17" / "bin").is_dir():
                bindir = str(prefix / "usr" / "lib" / "postgresql" / "17" / "bin")
            elif (prefix / "bin").is_dir():
                bindir = str(prefix / "bin")
        if (prefix / "usr" / "share" / "postgresql" / "17").is_dir():
            sharedir = str(prefix / "usr" / "share" / "postgresql" / "17")
        elif (prefix / "share" / "postgresql").is_dir():
            sharedir = str(prefix / "share" / "postgresql")
        elif (prefix / "share").is_dir():
            sharedir = str(prefix / "share")
        if not os.environ.get("LIBPQ"):
            for cand in (
                prefix / "lib" / "libpq.so",
                prefix / "lib" / "libpq.so.5",
                prefix / "lib" / "libpq.dylib",
                prefix / "lib" / "libpq.5.dylib",
            ):
                if cand.exists():
                    os.environ["LIBPQ"] = str(cand)
                    break
    return bindir, sharedir


def run_pg_benchmarks(
    pg_bindir: str | None,
    pg_sharedir: str | None,
    work_dir: str | None,
    rows: int,
    vec_rows: int,
) -> tuple[dict, dict]:
    log_tmp = tempfile.TemporaryDirectory(prefix="treedb-pg17-logs-", dir=work_dir)
    cluster_args = SimpleNamespace(
        pg_bindir=pg_bindir,
        pg_sharedir=pg_sharedir,
        work_dir=work_dir,
        output=Path(log_tmp.name),
    )
    num_depts = 50
    depts = [f"dept_{i:02d}" for i in range(num_depts)]
    want_groups = min(rows, num_depts)

    with log_tmp, Cluster(cluster_args, "multi-engine-pg17") as cluster:
        with cluster.connection() as conn:
            conn.query("SET statement_timeout = 0")
            pg_version = conn.scalar("SHOW server_version").decode(errors="replace")

            # --- 1. HTAP: identical htap_events schema + workload ---
            conn.query(
                """
                CREATE TABLE htap_events (
                    id BIGINT PRIMARY KEY,
                    dept TEXT NOT NULL,
                    amount BIGINT NOT NULL
                )
                """
            )
            batch_size = 2000
            t0 = time.perf_counter()
            for base in range(0, rows, batch_size):
                n = min(batch_size, rows - base)
                values_sql = ",".join(
                    f"({base + i},'{depts[(base + i) % num_depts]}',{((base + i) * 17) % 10000})"
                    for i in range(n)
                )
                conn.query(f"INSERT INTO htap_events (id, dept, amount) VALUES {values_sql}")
            htap_load_sec = max(time.perf_counter() - t0, 1e-9)
            conn.query("ANALYZE htap_events")

            # Warmup + timed GROUP BY dept
            groupby_sql = "SELECT dept, SUM(amount) FROM htap_events GROUP BY dept ORDER BY dept"
            for _ in range(3):
                _, _, r = conn.query(groupby_sql)
                if len(r) != want_groups:
                    raise RuntimeError(f"PG GROUP BY returned {len(r)} groups, want {want_groups}")

            group_lats_ms: list[float] = []
            for _ in range(25):
                st = time.perf_counter()
                _, _, r = conn.query(groupby_sql)
                group_lats_ms.append((time.perf_counter() - st) * 1000.0)
                if len(r) != want_groups:
                    raise RuntimeError(f"PG GROUP BY returned {len(r)} groups, want {want_groups}")

            # Timed point lookups
            conn.query("PREPARE htap_pt (BIGINT) AS SELECT id, dept, amount FROM htap_events WHERE id = $1")
            rng = random.Random(42)
            pt_lats_us: list[float] = []
            for _ in range(500):
                target = rng.randrange(rows)
                st = time.perf_counter()
                _, _, r = conn.query(f"EXECUTE htap_pt({target})")
                pt_lats_us.append((time.perf_counter() - st) * 1e6)
                if len(r) != 1:
                    raise RuntimeError(f"PG point lookup id={target} returned {len(r)} rows")

            pg_htap = {
                "op": "pg17_htap",
                "engine": f"postgresql_{pg_version}",
                "rows": rows,
                "load_rows_s": int(rows / htap_load_sec),
                "groupby_p50_ms": round1(percentile(group_lats_ms, 0.50)),
                "groupby_p95_ms": round1(percentile(group_lats_ms, 0.95)),
                "point_p50_us": round1(percentile(pt_lats_us, 0.50)),
                "point_p95_us": round1(percentile(pt_lats_us, 0.95)),
            }

            # --- 2. Vector ANN: pgvector HNSW cosine ---
            pgvector_available = False
            try:
                conn.query("CREATE EXTENSION vector")
                pgvector_available = True
            except PGError as exc:
                pg_vec = {
                    "op": "pg17_pgvector",
                    "engine": f"postgresql_{pg_version}",
                    "pgvector_available": False,
                    "reason": str(exc).splitlines()[0],
                    "rows": vec_rows,
                    "dim": 128,
                }
                return pg_htap, pg_vec

            if pgvector_available:
                dim = 128
                conn.query(
                    f"""
                    CREATE TABLE vec_items (
                        id TEXT PRIMARY KEY,
                        cat BIGINT NOT NULL,
                        emb vector({dim}) NOT NULL
                    )
                    """
                )
                vec_batch = 500
                tv0 = time.perf_counter()
                for base in range(0, vec_rows, vec_batch):
                    n = min(vec_batch, vec_rows - base)
                    vals = ",".join(
                        f"('v{base + i:06d}',{(base + i) % 10},'{make_unit_vec_literal(base + i + 1, dim)}')"
                        for i in range(n)
                    )
                    conn.query(f"INSERT INTO vec_items (id, cat, emb) VALUES {vals}")
                vec_load_sec = max(time.perf_counter() - tv0, 1e-9)

                tr0 = time.perf_counter()
                conn.query(
                    "CREATE INDEX vec_items_emb_hnsw ON vec_items USING hnsw (emb vector_cosine_ops)"
                )
                reindex_sec = time.perf_counter() - tr0
                conn.query("ANALYZE vec_items")

                # Warmup 5 queries
                for i in range(5):
                    qv = make_unit_vec_literal(800000 + i, dim)
                    conn.query(
                        "SELECT id, emb <=> $1::vector AS dist FROM vec_items ORDER BY dist ASC LIMIT 10",
                        qv,
                    )

                vec_lats_ms: list[float] = []
                for i in range(100):
                    qv = make_unit_vec_literal(900000 + i, dim)
                    st = time.perf_counter()
                    _, _, r = conn.query(
                        "SELECT id, emb <=> $1::vector AS dist FROM vec_items ORDER BY dist ASC LIMIT 10",
                        qv,
                    )
                    vec_lats_ms.append((time.perf_counter() - st) * 1000.0)
                    if len(r) != 10:
                        raise RuntimeError(f"pgvector ANN iter {i} returned {len(r)} rows, want 10")

                pg_vec = {
                    "op": "pg17_pgvector",
                    "engine": f"postgresql_{pg_version}+pgvector",
                    "pgvector_available": True,
                    "rows": vec_rows,
                    "dim": dim,
                    "load_rows_s": int(vec_rows / vec_load_sec),
                    "reindex_sec": round2(reindex_sec),
                    "ann_p50_ms": round1(percentile(vec_lats_ms, 0.50)),
                    "ann_p95_ms": round1(percentile(vec_lats_ms, 0.95)),
                }
                return pg_htap, pg_vec

    raise RuntimeError("unreachable")


def format_markdown(
    tdb_htap: dict,
    tdb_vec: dict,
    pg_htap: dict | None,
    pg_vec: dict | None,
) -> str:
    def fmt_speedup(pg_val: float | None, tdb_val: float | None) -> str:
        if pg_val is None or tdb_val is None or tdb_val <= 0:
            return "n/a"
        return f"{pg_val / tdb_val:.2f}x"

    pg_htap_load = f"{pg_htap['load_rows_s']:,}" if pg_htap else "skipped"
    pgv_ok = pg_vec is not None and pg_vec.get("pgvector_available") is True
    pg_vec_load = (
        f"{pg_vec['load_rows_s']:,}"
        if pgv_ok
        else ("unavailable" if pg_vec else "skipped")
    )

    lines = [
        "## Multi-Engine Native SQL vs PostgreSQL 17 (+ pgvector)",
        "",
        "| Workload | Metric | TreeDB Native SQL | PostgreSQL 17 | Speedup (PG / TreeDB) |",
        "| --- | --- | ---: | ---: | ---: |",
        f"| HTAP (`{tdb_htap['rows']:,}` rows) | Load (rows/s) | {tdb_htap['load_rows_s']:,} | {pg_htap_load} | - |",
        f"| HTAP (`GROUP BY dept`) | p50 (ms) | {tdb_htap['groupby_p50_ms']} | {pg_htap['groupby_p50_ms'] if pg_htap else 'skipped'} | {fmt_speedup(pg_htap['groupby_p50_ms'], tdb_htap['groupby_p50_ms']) if pg_htap else 'n/a'} |",
        f"| HTAP (`GROUP BY dept`) | p95 (ms) | {tdb_htap['groupby_p95_ms']} | {pg_htap['groupby_p95_ms'] if pg_htap else 'skipped'} | {fmt_speedup(pg_htap['groupby_p95_ms'], tdb_htap['groupby_p95_ms']) if pg_htap else 'n/a'} |",
        f"| HTAP (Point Lookup) | p50 (us) | {tdb_htap['point_p50_us']} | {pg_htap['point_p50_us'] if pg_htap else 'skipped'} | {fmt_speedup(pg_htap['point_p50_us'], tdb_htap['point_p50_us']) if pg_htap else 'n/a'} |",
        f"| HTAP (Point Lookup) | p95 (us) | {tdb_htap['point_p95_us']} | {pg_htap['point_p95_us'] if pg_htap else 'skipped'} | {fmt_speedup(pg_htap['point_p95_us'], tdb_htap['point_p95_us']) if pg_htap else 'n/a'} |",
        f"| Vector (`{tdb_vec['rows']:,}x{tdb_vec['dim']}d`) | Load (rows/s) | {tdb_vec['load_rows_s']:,} | {pg_vec_load} | - |",
        f"| Vector (`REINDEX` / HNSW build) | Build (s) | {tdb_vec.get('reindex_sec', 'n/a')} | {pg_vec['reindex_sec'] if pgv_ok else ('unavailable' if pg_vec else 'skipped')} | {fmt_speedup(pg_vec['reindex_sec'], tdb_vec.get('reindex_sec')) if pgv_ok else 'n/a'} |",
        f"| Vector (Top-10 Cosine ANN) | p50 (ms) | {tdb_vec['ann_p50_ms']} | {pg_vec['ann_p50_ms'] if pgv_ok else ('unavailable' if pg_vec else 'skipped')} | {fmt_speedup(pg_vec['ann_p50_ms'], tdb_vec['ann_p50_ms']) if pgv_ok else 'n/a'} |",
        f"| Vector (Top-10 Cosine ANN) | p95 (ms) | {tdb_vec['ann_p95_ms']} | {pg_vec['ann_p95_ms'] if pgv_ok else ('unavailable' if pg_vec else 'skipped')} | {fmt_speedup(pg_vec['ann_p95_ms'], tdb_vec['ann_p95_ms']) if pgv_ok else 'n/a'} |",
        f"| Vector (Recall@10) | Accuracy | {tdb_vec.get('recall_at_10', 'n/a')} | - | - |",
    ]
    return "\n".join(lines) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pg-prefix", default=None, help="PostgreSQL 17 install prefix (e.g. /usr/lib/postgresql/17)")
    ap.add_argument("--pg-bindir", default=None, help="Explicit path to PostgreSQL bin directory")
    ap.add_argument("--work-dir", default=None, help="Base temp directory for disposable PG cluster")
    ap.add_argument("--native-bin", default=None, help="Path to prebuilt native-sql-bench binary")
    ap.add_argument("--rows", type=int, default=64000, help="HTAP row count (default: 64000)")
    ap.add_argument("--vec-rows", type=int, default=50000, help="128d vector row count (default: 50000)")
    ap.add_argument("--skip-pg", action="store_true", help="Skip PostgreSQL 17 comparison and run TreeDB only")
    ap.add_argument("--json-out", default=None, help="Optional path to write JSONL records")
    ap.add_argument("--md-out", default=None, help="Optional path to write Markdown summary table")
    args = ap.parse_args()

    records: list[dict] = []
    with tempfile.TemporaryDirectory(prefix="treedb-wave4c-") as tmp_str:
        tmp_dir = Path(tmp_str)
        native_bin = Path(args.native_bin).resolve() if args.native_bin else build_native_sql_bench(tmp_dir)
        tdb_res = run_treedb_multi_engine(native_bin, args.rows, args.vec_rows)
        tdb_htap = tdb_res["multi_engine_hybrid"]
        tdb_vec = tdb_res["multi_engine_vector"]
        records.extend([tdb_htap, tdb_vec])

    pg_htap: dict | None = None
    pg_vec: dict | None = None
    if not args.skip_pg:
        pg_bindir, pg_sharedir = resolve_pg_paths(args.pg_prefix, args.pg_bindir)
        pg_htap, pg_vec = run_pg_benchmarks(
            pg_bindir=pg_bindir,
            pg_sharedir=pg_sharedir,
            work_dir=args.work_dir,
            rows=args.rows,
            vec_rows=args.vec_rows,
        )
        records.extend([pg_htap, pg_vec])

    for rec in records:
        print(json.dumps(rec), flush=True)

    md = format_markdown(tdb_htap, tdb_vec, pg_htap, pg_vec)
    print("\n" + md, flush=True)

    if args.json_out:
        Path(args.json_out).write_text("\n".join(json.dumps(r) for r in records) + "\n")
    if args.md_out:
        Path(args.md_out).write_text(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
